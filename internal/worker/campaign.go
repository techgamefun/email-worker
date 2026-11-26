package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/nikolalohinski/gonja/v2/builtins"
	"github.com/nikolalohinski/gonja/v2/config"
	"github.com/nikolalohinski/gonja/v2/exec"
	"github.com/nikolalohinski/gonja/v2/loaders"
)

const campaignRecipientLease = 15 * time.Minute

var htmlTags = regexp.MustCompile(`<[^>]*>`)
var htmlScriptsAndStyles = regexp.MustCompile(`(?is)<(script|style)\b[^>]*>.*?</(script|style)\s*>`)
var htmlBlockElements = regexp.MustCompile(`(?i)</?(address|article|blockquote|br|div|h[1-4]|li|p|pre|section|tr)\b[^>]*>`)

type campaignClaim struct {
	recipientID  string
	campaignID   string
	accountID    string
	organization string
	ownerID      string
	timezone     string
	dailyLimit   int
	windowStart  int
	windowEnd    int
}

func (r *Runner) claimDueCampaignRecipient(ctx context.Context) (string, error) {
	tx, err := r.database.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin campaign recipient claim: %w", err)
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `
		UPDATE email_campaign_recipients
		SET status = 'failed',
			error_message = 'The worker stopped while sending this email; delivery status is unknown.',
			updated_at = now()
		WHERE status = 'processing' AND updated_at < now() - $1::interval
	`, fmt.Sprintf("%f seconds", campaignRecipientLease.Seconds()))
	if err != nil {
		return "", fmt.Errorf("expire stalled campaign recipients: %w", err)
	}
	_, err = tx.Exec(ctx, `
		UPDATE email_campaigns c SET status = 'completed', updated_at = now()
		WHERE c.status = 'running' AND NOT EXISTS (
			SELECT 1 FROM email_campaign_recipients r
			WHERE r.campaign_id = c.id AND r.status IN ('pending', 'processing')
		)
	`)
	if err != nil {
		return "", fmt.Errorf("complete inactive campaigns: %w", err)
	}
	var claim campaignClaim
	err = tx.QueryRow(ctx, `
		SELECT r.id::text, c.id::text, r.gmail_account_id::text,
		       c.org_id::text, c.created_by::text, c.timezone,
		       c.daily_limit_per_account, c.send_window_start_hour,
		       c.send_window_end_hour
		FROM email_campaign_recipients r
		JOIN email_campaigns c ON c.id = r.campaign_id
		WHERE r.status = 'pending' AND r.scheduled_at <= now()
		  AND c.status = 'running'
		  AND NOT EXISTS (
			SELECT 1 FROM email_campaign_recipients active
			WHERE active.gmail_account_id = r.gmail_account_id
			  AND active.status = 'processing'
		  )
		ORDER BY r.scheduled_at, r.id
		LIMIT 1
		FOR UPDATE OF r SKIP LOCKED
	`).Scan(
		&claim.recipientID, &claim.campaignID, &claim.accountID,
		&claim.organization, &claim.ownerID, &claim.timezone,
		&claim.dailyLimit, &claim.windowStart, &claim.windowEnd,
	)
	if err == pgx.ErrNoRows {
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit empty campaign claim: %w", err)
		}
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find due campaign recipient: %w", err)
	}
	var accountLocked bool
	if err := tx.QueryRow(ctx, `
		SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))
	`, claim.accountID).Scan(&accountLocked); err != nil {
		return "", fmt.Errorf("lock campaign Gmail account: %w", err)
	}
	if !accountLocked {
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit busy campaign account: %w", err)
		}
		return "", nil
	}
	var accountHasProcessingRecipient bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM email_campaign_recipients
			WHERE gmail_account_id = $1 AND status = 'processing' AND id <> $2
		)
	`, claim.accountID, claim.recipientID).Scan(&accountHasProcessingRecipient); err != nil {
		return "", fmt.Errorf("check account campaign delivery lease: %w", err)
	}
	if accountHasProcessingRecipient {
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit account delivery lease check: %w", err)
		}
		return "", nil
	}
	slot, err := campaignAccountSlot(
		ctx, tx, claim.campaignID, claim.accountID, claim.timezone,
		claim.dailyLimit, claim.windowStart, claim.windowEnd, time.Now().UTC(),
	)
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	if slot.After(now) {
		if _, err := tx.Exec(ctx, `
			UPDATE email_campaign_recipients SET scheduled_at = $2, updated_at = $3
			WHERE id = $1
		`, claim.recipientID, slot, now); err != nil {
			return "", fmt.Errorf("reschedule campaign recipient: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit campaign recipient reschedule: %w", err)
		}
		return "", nil
	}
	var ownerActive bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM users u
			JOIN organization_memberships m
			  ON m.user_id = u.id AND m.organization_id = $2 AND m.is_active = true
			WHERE u.id = $1 AND u.is_active = true
		)
	`, claim.ownerID, claim.organization).Scan(&ownerActive); err != nil {
		return "", fmt.Errorf("validate campaign owner: %w", err)
	}
	if !ownerActive {
		if _, err := tx.Exec(ctx, `
			UPDATE email_campaign_recipients SET status = 'failed',
				error_message = 'The campaign owner or campaign could not be loaded.',
				updated_at = $2 WHERE id = $1
		`, claim.recipientID, now); err != nil {
			return "", fmt.Errorf("fail campaign recipient with inactive owner: %w", err)
		}
		if err := completeCampaignInTx(ctx, tx, claim.campaignID, now); err != nil {
			return "", err
		}
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit failed campaign recipient: %w", err)
		}
		return "", nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE email_campaign_recipients
		SET status = 'processing', attempts = attempts + 1, updated_at = $2
		WHERE id = $1
	`, claim.recipientID, now); err != nil {
		return "", fmt.Errorf("mark campaign recipient processing: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit campaign recipient claim: %w", err)
	}
	return claim.recipientID, nil
}

func campaignAccountSlot(
	ctx context.Context,
	tx pgx.Tx,
	campaignID, accountID, timezone string,
	dailyLimit, startHour, endHour int,
	start time.Time,
) (time.Time, error) {
	location, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("load campaign timezone %q: %w", timezone, err)
	}
	candidate := start.In(location)
	for attempts := 0; attempts < 370; attempts++ {
		if candidate.Weekday() == time.Saturday {
			candidate = campaignBusinessDayStart(candidate.AddDate(0, 0, 2), startHour, location)
			continue
		}
		if candidate.Weekday() == time.Sunday {
			candidate = campaignBusinessDayStart(candidate.AddDate(0, 0, 1), startHour, location)
			continue
		}
		windowStart := time.Date(candidate.Year(), candidate.Month(), candidate.Day(), startHour, 0, 0, 0, location)
		windowEnd := time.Date(candidate.Year(), candidate.Month(), candidate.Day(), endHour, 0, 0, 0, location)
		if candidate.Before(windowStart) {
			candidate = windowStart
		} else if !candidate.Before(windowEnd) {
			candidate = campaignBusinessDayStart(candidate.AddDate(0, 0, 1), startHour, location)
			continue
		}
		nextDay := time.Date(candidate.Year(), candidate.Month(), candidate.Day()+1, 0, 0, 0, 0, location)
		var count int
		err := tx.QueryRow(ctx, `
			SELECT count(*) FROM email_campaign_deliveries
			WHERE campaign_id = $1 AND gmail_account_id = $2
			  AND sent_at >= $3 AND sent_at < $4
		`, campaignID, accountID, time.Date(candidate.Year(), candidate.Month(), candidate.Day(), 0, 0, 0, 0, location).UTC(), nextDay.UTC()).Scan(&count)
		if err != nil {
			return time.Time{}, fmt.Errorf("count campaign messages for daily limit: %w", err)
		}
		if count < dailyLimit {
			return candidate.UTC(), nil
		}
		candidate = campaignBusinessDayStart(candidate.AddDate(0, 0, 1), startHour, location)
	}
	return time.Time{}, fmt.Errorf("could not find an available campaign send slot")
}

func campaignBusinessDayStart(day time.Time, startHour int, location *time.Location) time.Time {
	for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
		day = day.AddDate(0, 0, 1)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), startHour, 0, 0, 0, location)
}

func completeCampaignInTx(ctx context.Context, tx pgx.Tx, campaignID string, now time.Time) error {
	_, err := tx.Exec(ctx, `
		UPDATE email_campaigns c SET status = 'completed', updated_at = $2
		WHERE c.id = $1 AND c.status = 'running' AND NOT EXISTS (
			SELECT 1 FROM email_campaign_recipients r
			WHERE r.campaign_id = c.id AND r.status IN ('pending', 'processing')
		)
	`, campaignID, now)
	if err != nil {
		return fmt.Errorf("complete email campaign: %w", err)
	}
	return nil
}

func (r *Runner) maybeCompleteCampaign(ctx context.Context, campaignID string) error {
	_, err := r.database.Exec(ctx, `
		UPDATE email_campaigns c SET status = 'completed', updated_at = now()
		WHERE c.id = $1 AND c.status = 'running' AND NOT EXISTS (
			SELECT 1 FROM email_campaign_recipients r
			WHERE r.campaign_id = c.id AND r.status IN ('pending', 'processing')
		)
	`, campaignID)
	if err != nil {
		return fmt.Errorf("complete email campaign: %w", err)
	}
	return nil
}

func (r *Runner) processCampaignRecipient(ctx context.Context, recipientID string) error {
	detail, retry, err := r.deliverCampaignRecipient(ctx, recipientID)
	if err == nil {
		return nil
	}
	if retry {
		tag, saveErr := r.database.Exec(ctx, `
			UPDATE email_campaign_recipients SET status = 'pending',
				scheduled_at = now() + interval '15 minutes', error_message = $2,
				email_verification_status = 'dns_error',
				email_verification_checked_at = now(), updated_at = now()
			WHERE id = $1 AND status = 'processing' AND attempts < 3
		`, recipientID, detail)
		if saveErr != nil {
			return fmt.Errorf("email delivery failed (%v), and retry could not be scheduled: %w", err, saveErr)
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
	}
	if detail == "" {
		detail = "The email could not be sent due to an unexpected worker error."
	}
	tx, txErr := r.database.Begin(ctx)
	if txErr != nil {
		return fmt.Errorf("email delivery failed (%v), and failure status could not be saved: %w", err, txErr)
	}
	defer tx.Rollback(ctx)
	var campaignID string
	saveErr := tx.QueryRow(ctx, `
		UPDATE email_campaign_recipients SET status = 'failed',
			error_message = $2, updated_at = now()
		WHERE id = $1 AND status = 'processing'
		RETURNING campaign_id::text
	`, recipientID, detail).Scan(&campaignID)
	if saveErr != nil && saveErr != pgx.ErrNoRows {
		return fmt.Errorf("email delivery failed (%v), and failure status could not be saved: %w", err, saveErr)
	}
	if saveErr == nil {
		if err := completeCampaignInTx(ctx, tx, campaignID, time.Now().UTC()); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit failed campaign delivery: %w", err)
	}
	r.logger.Error("campaign recipient delivery failed", "recipient_id", recipientID, "detail", detail, "error", err)
	return nil
}

type followUpStep struct {
	TemplateID string `json:"template_id"`
	DelayDays  int    `json:"delay_days"`
}

type campaignDelivery struct {
	orgID          string
	campaignID     string
	companyID      string
	contactID      string
	accountID      string
	ownerID        string
	currentStep    int
	attempts       int
	campaignStatus string
	templateID     string
	followUpsJSON  []byte
	verifyMX       bool
	timezone       string
	dailyLimit     int
	windowStart    int
	windowEnd      int
	userEmail      *string
	role           *string
	accountEmail   *string
	encryptedToken *string
}

func (r *Runner) deliverCampaignRecipient(ctx context.Context, recipientID string) (string, bool, error) {
	var item campaignDelivery
	err := r.database.QueryRow(ctx, `
		SELECT c.org_id::text, c.id::text, r.company_id::text, r.contact_id::text,
		       r.gmail_account_id::text, c.created_by::text, r.current_step, r.attempts,
		       c.status, c.template_id::text, c.follow_up_steps, c.verify_mx,
		       c.timezone, c.daily_limit_per_account, c.send_window_start_hour,
		       c.send_window_end_hour, u.email, m.role, a.email_address,
		       a.encrypted_refresh_token
		FROM email_campaign_recipients r
		JOIN email_campaigns c ON c.id = r.campaign_id
		LEFT JOIN users u ON u.id = c.created_by AND u.is_active = true
		LEFT JOIN organization_memberships m
		  ON m.user_id = u.id AND m.organization_id = c.org_id AND m.is_active = true
		LEFT JOIN connected_gmail_accounts a
		  ON a.id = r.gmail_account_id AND a.org_id = c.org_id
		WHERE r.id = $1 AND r.status = 'processing'
	`, recipientID).Scan(
		&item.orgID, &item.campaignID, &item.companyID, &item.contactID,
		&item.accountID, &item.ownerID, &item.currentStep, &item.attempts,
		&item.campaignStatus, &item.templateID, &item.followUpsJSON, &item.verifyMX,
		&item.timezone, &item.dailyLimit, &item.windowStart, &item.windowEnd,
		&item.userEmail, &item.role, &item.accountEmail, &item.encryptedToken,
	)
	if err == pgx.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "The campaign recipient could not be loaded.", false, fmt.Errorf("load campaign recipient: %w", err)
	}
	if item.campaignStatus != "running" {
		status := "cancelled"
		if item.campaignStatus == "paused" {
			status = "pending"
		}
		if _, err := r.database.Exec(ctx, `
			UPDATE email_campaign_recipients SET status = $2, updated_at = now()
			WHERE id = $1 AND status = 'processing'
		`, recipientID, status); err != nil {
			return "Campaign status changed before delivery.", false, fmt.Errorf("restore recipient after campaign status change: %w", err)
		}
		return "", false, nil
	}
	if item.userEmail == nil || item.role == nil {
		return "The campaign owner is no longer active.", false, fmt.Errorf("campaign owner is inactive")
	}
	if item.accountEmail == nil || item.encryptedToken == nil {
		return "The connected Gmail account is unavailable.", false, fmt.Errorf("Gmail account is unavailable")
	}
	var assigned bool
	if err := r.database.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM user_gmail_assignments
			WHERE org_id = $1 AND user_id = $2 AND gmail_account_id = $3
		)
	`, item.orgID, item.ownerID, item.accountID).Scan(&assigned); err != nil {
		return "The Gmail account assignment could not be checked.", false, err
	}
	if !assigned {
		return "The Gmail account is no longer assigned to the campaign owner.", false, fmt.Errorf("Gmail account assignment was removed")
	}
	var followUps []followUpStep
	if err := json.Unmarshal(item.followUpsJSON, &followUps); err != nil {
		return "The campaign follow-up steps are invalid.", false, fmt.Errorf("decode campaign follow-up steps: %w", err)
	}
	templateID := item.templateID
	if item.currentStep > 0 {
		index := item.currentStep - 1
		if index < 0 || index >= len(followUps) || followUps[index].TemplateID == "" {
			return "The campaign follow-up step could not be loaded.", false, fmt.Errorf("invalid campaign step %d", item.currentStep)
		}
		templateID = followUps[index].TemplateID
	}
	var subject, body string
	if err := r.database.QueryRow(ctx, `
		SELECT subject, body_content FROM email_templates
		WHERE id = $1 AND org_id = $2
	`, templateID, item.orgID).Scan(&subject, &body); err != nil {
		return "The campaign email template no longer exists.", false, fmt.Errorf("load campaign template: %w", err)
	}
	contextData, recipientEmail, err := r.loadCampaignContext(ctx, item)
	if err != nil {
		return err.Error(), false, err
	}
	if recipientEmail == "" {
		return "The selected contact no longer has a business email address.", false, fmt.Errorf("campaign contact has no email")
	}
	normalized, err := NormalizeEmail(recipientEmail)
	if err != nil {
		return "The selected contact does not have a valid email address.", false, err
	}
	var verifiedAt *time.Time
	var verificationStatus *string
	if err := r.database.QueryRow(ctx, `
		SELECT email_verification_status, email_verification_checked_at
		FROM email_campaign_recipients WHERE id = $1
	`, recipientID).Scan(&verificationStatus, &verifiedAt); err != nil {
		return "The recipient verification status could not be loaded.", false, fmt.Errorf("load email verification status: %w", err)
	}
	if item.verifyMX {
		cached := verificationStatus != nil && *verificationStatus == "valid" &&
			verifiedAt != nil && verifiedAt.After(time.Now().UTC().Add(-30*24*time.Hour))
		if !cached {
			verifyCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			state, verifyErr := verifyEmailMX(verifyCtx, normalized)
			cancel()
			if verifyErr != nil && state == "dns_error" && item.attempts < 3 {
				return "DNS verification was unavailable; retrying shortly.", true, verifyErr
			}
			if state != "valid" {
				detail := "DNS could not verify the recipient mail domain."
				if state == "no_mx" {
					detail = "The recipient domain has no MX or fallback address records."
				}
				_, updateErr := r.database.Exec(ctx, `
					UPDATE email_campaign_recipients SET status = 'failed',
						error_message = $2, email_verification_status = $3,
						email_verification_checked_at = now(), updated_at = now()
					WHERE id = $1 AND status = 'processing'
				`, recipientID, detail, state)
				if updateErr != nil {
					return detail, false, updateErr
				}
				if err := r.maybeCompleteCampaign(ctx, item.campaignID); err != nil {
					return detail, false, err
				}
				return "", false, nil
			}
			if _, err := r.database.Exec(ctx, `
				UPDATE email_campaign_recipients SET email_verification_status = 'valid',
					email_verification_checked_at = now(), updated_at = now() WHERE id = $1
			`, recipientID); err != nil {
				return "The email verification result could not be saved.", false, err
			}
		}
	}
	if reason, err := r.emailSuppressionReason(ctx, item.orgID, normalized); err != nil {
		return "The recipient suppression status could not be checked.", false, err
	} else if reason != "" {
		return "Sending is blocked because this address is on the platform-wide do-not-contact list.", false, fmt.Errorf("recipient is suppressed (%s)", reason)
	}
	renderedSubject, err := RenderCampaignTemplate(subject, contextData, false)
	if err != nil {
		return "The campaign email template could not be rendered.", false, err
	}
	renderedBody, err := RenderCampaignTemplate(body, contextData, true)
	if err != nil {
		return "The campaign email template could not be rendered.", false, err
	}
	renderedSubject = strings.TrimSpace(renderedSubject)
	if renderedSubject == "" || strings.ContainsAny(renderedSubject, "\r\n") || utf8.RuneCountInString(renderedSubject) > 998 {
		return "The rendered subject must be non-empty, single-line, and no longer than 998 characters.", false, fmt.Errorf("invalid rendered subject")
	}
	if utf8.RuneCountInString(renderedBody) > 500_000 {
		return "The rendered email body is too large.", false, fmt.Errorf("rendered email body exceeds limit")
	}
	unsubscribeURL, oneClickURL, err := r.CampaignUnsubscribeURLs(item.orgID, normalized)
	if err != nil {
		return "The email unsubscribe link could not be generated.", false, err
	}
	htmlBody := appendUnsubscribeHTML(renderedBody, unsubscribeURL)
	plainBody := appendUnsubscribeText(htmlToPlainText(renderedBody), unsubscribeURL)
	raw, err := NewCampaignMessage(*item.accountEmail, normalized, renderedSubject, plainBody, htmlBody, unsubscribeURL, oneClickURL)
	if err != nil {
		return "The campaign email could not be prepared.", false, err
	}
	client, err := r.gmailClient(ctx, item.accountID, *item.encryptedToken)
	if err != nil {
		return "Gmail authorization failed. Reconnect the account and approve the requested permissions.", false, err
	}
	var sent struct {
		ID       string `json:"id"`
		ThreadID string `json:"threadId"`
	}
	if err := client.request(ctx, "POST", "/messages/send", map[string]string{"raw": raw}, &sent); err != nil {
		return "The email could not be sent; delivery status may be unknown and will not be retried.", false, err
	}
	if sent.ID == "" || sent.ThreadID == "" {
		return "Google returned an invalid send response; delivery status may be unknown and will not be retried.", false, fmt.Errorf("Gmail response omitted message or thread ID")
	}
	if err := r.persistCampaignDelivery(ctx, recipientID, item, normalized, sent.ID, sent.ThreadID, followUps); err != nil {
		return "The email was sent, but its delivery record could not be saved; status is uncertain and it will not be retried.", false, err
	}
	return "", false, nil
}

func (r *Runner) loadCampaignContext(ctx context.Context, item campaignDelivery) (map[string]any, string, error) {
	var company map[string]any
	var companyName, normalizedName, website, domain, industry, city, state, softwareNeed, leadStatus *string
	var leadScore *int
	var createdAt time.Time
	if err := r.database.QueryRow(ctx, `
		SELECT name, normalized_name, website, domain, industry, city, state,
		       software_need, lead_score, lead_status, created_at
		FROM companies WHERE id = $1 AND organization_id = $2
	`, item.companyID, item.orgID).Scan(
		&companyName, &normalizedName, &website, &domain, &industry, &city, &state,
		&softwareNeed, &leadScore, &leadStatus, &createdAt,
	); err != nil {
		return nil, "", fmt.Errorf("load campaign company: %w", err)
	}
	var contactName, role, email, phone *string
	var publiclyListed bool
	if err := r.database.QueryRow(ctx, `
		SELECT name, role, business_email, business_phone, is_publicly_listed
		FROM contacts WHERE id = $1 AND company_id = $2 AND organization_id = $3
	`, item.contactID, item.companyID, item.orgID).Scan(
		&contactName, &role, &email, &phone, &publiclyListed,
	); err != nil {
		return nil, "", fmt.Errorf("load campaign contact: %w", err)
	}
	var organizationName string
	if err := r.database.QueryRow(ctx, `SELECT name FROM organizations WHERE id = $1`, item.orgID).Scan(&organizationName); err != nil {
		return nil, "", fmt.Errorf("load campaign organization: %w", err)
	}
	senderEmail, err := r.database.Query(ctx, `
		SELECT email_address FROM connected_gmail_accounts
		WHERE id = $1 AND org_id = $2
	`, item.accountID, item.orgID)
	if err != nil {
		return nil, "", fmt.Errorf("load campaign sender: %w", err)
	}
	var accountEmail string
	if !senderEmail.Next() {
		senderEmail.Close()
		return nil, "", fmt.Errorf("connected Gmail account was not found")
	}
	if err := senderEmail.Scan(&accountEmail); err != nil {
		senderEmail.Close()
		return nil, "", fmt.Errorf("read campaign sender: %w", err)
	}
	senderEmail.Close()
	senderLocal := strings.SplitN(accountEmail, "@", 2)[0]
	senderName := strings.Title(strings.ToLower(strings.NewReplacer(".", " ", "_", " ").Replace(senderLocal)))
	leadStatusValue := any(nil)
	if leadStatus != nil {
		leadStatusValue = *leadStatus
	}
	company = map[string]any{
		"id": item.companyID, "name": nullableValue(companyName),
		"normalized_name": nullableValue(normalizedName), "website": nullableValue(website),
		"domain": nullableValue(domain), "industry": nullableValue(industry),
		"city": nullableValue(city), "state": nullableValue(state),
		"phone": nullableValue(phone), "status": leadStatusValue,
		"lead_status": leadStatusValue, "lead_score": nullableValue(leadScore),
		"software_need": nullableValue(softwareNeed), "created_at": createdAt,
		"crawled_text": "",
	}
	firstName, lastName := splitName(nullableValue(contactName))
	contextData := map[string]any{
		"company": company,
		"contact": map[string]any{
			"id": item.contactID, "name": nullableValue(contactName),
			"first_name": firstName, "last_name": lastName, "role": nullableValue(role),
			"email": nullableValue(email), "business_email": nullableValue(email),
			"phone": nullableValue(phone), "business_phone": nullableValue(phone),
			"is_publicly_listed": publiclyListed,
		},
		"sender": map[string]any{
			"name": senderName, "email": accountEmail, "role": nullableValue(item.role),
			"organization": organizationName,
		},
	}
	crawledText, err := r.companyCrawledText(ctx, item.orgID, stringOrEmpty(domain), stringOrEmpty(website))
	if err != nil {
		return nil, "", err
	}
	company["crawled_text"] = crawledText
	return contextData, stringOrEmpty(email), nil
}

func (r *Runner) companyCrawledText(ctx context.Context, organizationID, domain, website string) (string, error) {
	host := strings.ToLower(strings.TrimSpace(domain))
	if host == "" {
		host = strings.TrimSpace(website)
		if !strings.Contains(host, "://") {
			host = "https://" + host
		}
		parsed, err := url.Parse(host)
		if err == nil {
			host = parsed.Hostname()
		}
	}
	host = strings.TrimPrefix(host, "www.")
	if host == "" {
		return "", nil
	}
	rows, err := r.database.Query(ctx, `
		SELECT c.home_content, c.about_content, c.service_content,
		       c.contact_content, c.goals_content, c.blog_content
		FROM websites w LEFT JOIN website_crawls c ON c.id = w.crawl_id
		WHERE w.organization_id = $1 AND w.domain = $2
		ORDER BY w.updated_at DESC
	`, organizationID, host)
	if err != nil {
		return "", fmt.Errorf("load company crawl text: %w", err)
	}
	defer rows.Close()
	var sections []string
	labels := []string{"Home", "About", "Services", "Contact", "Goals", "Blog"}
	for rows.Next() {
		values := make([]*string, len(labels))
		scanTargets := make([]any, len(labels))
		for i := range values {
			scanTargets[i] = &values[i]
		}
		if err := rows.Scan(scanTargets...); err != nil {
			return "", fmt.Errorf("read company crawl text: %w", err)
		}
		for i, value := range values {
			if value != nil && strings.TrimSpace(*value) != "" {
				sections = append(sections, labels[i]+":\n"+strings.TrimSpace(*value))
			}
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("iterate company crawl text: %w", err)
	}
	text := strings.Join(sections, "\n\n")
	if utf8.RuneCountInString(text) > 50_000 {
		text = string([]rune(text)[:50_000])
	}
	return text, nil
}

// RenderCampaignTemplate renders a campaign template with the production sandbox.
func RenderCampaignTemplate(source string, contextData map[string]any, autoescape bool) (string, error) {
	configuration := config.New()
	configuration.StrictUndefined = true
	configuration.AutoEscape = autoescape
	loader := loaders.MustNewShiftedLoader("campaign-template", strings.NewReader(source), loaders.MustNewMemoryLoader(map[string]string{}))
	filters := exec.NewFilterSet(map[string]exec.FilterFunction{})
	filters.Update(builtins.Filters)
	defaultFilter := func(_ *exec.Evaluator, input *exec.Value, args *exec.VarArgs) *exec.Value {
		var fallback *exec.Value
		var boolean bool
		if err := args.Take(
			exec.PositionalArgument("default", exec.AsValue(""), func(value *exec.Value) error {
				fallback = value
				return nil
			}),
			exec.KeywordArgument("boolean", exec.AsValue(false), exec.BoolArgument(&boolean)),
		); err != nil {
			return exec.AsValue(exec.ErrInvalidCall(err))
		}
		if input.IsError() || input.IsNil() ||
			(input.IsString() && strings.TrimSpace(input.String()) == "") ||
			(boolean && !input.IsTrue()) {
			return fallback
		}
		return input
	}
	for _, name := range []string{"default", "d"} {
		if err := filters.Replace(name, defaultFilter); err != nil {
			return "", fmt.Errorf("configure campaign template filters: %w", err)
		}
	}
	if filters.Exists("safe") {
		if err := filters.Replace("safe", func(_ *exec.Evaluator, _ *exec.Value, _ *exec.VarArgs) *exec.Value {
			return exec.AsValue(fmt.Errorf("the safe filter is not available"))
		}); err != nil {
			return "", fmt.Errorf("configure campaign template filters: %w", err)
		}
	}
	environment := &exec.Environment{
		Context:           exec.EmptyContext(),
		Tests:             builtins.Tests,
		ControlStructures: builtins.ControlStructures,
		Filters:           filters,
	}
	template, err := exec.NewTemplate("campaign-template", configuration, loader, environment)
	if err != nil {
		return "", fmt.Errorf("parse campaign template: %w", err)
	}
	rendered, err := template.ExecuteToString(exec.NewContext(contextData))
	if err != nil {
		return "", fmt.Errorf("render campaign template: %w", err)
	}
	return rendered, nil
}

func (r *Runner) emailSuppressionReason(ctx context.Context, organizationID, email string) (string, error) {
	domain := email[strings.LastIndexByte(email, '@')+1:]
	labels := strings.Split(domain, ".")
	suffixes := make([]string, 0, len(labels))
	for i := range labels {
		suffixes = append(suffixes, strings.Join(labels[i:], "."))
	}
	var reason *string
	err := r.database.QueryRow(ctx, `
		SELECT reason FROM suppressed_contacts
		WHERE (organization_id = $1 OR global_dnc = true)
		  AND ((target_type = 'email' AND normalized_value = $2)
		    OR (target_type = 'domain' AND normalized_value = ANY($3::text[])))
		ORDER BY CASE target_type WHEN 'email' THEN 0 ELSE 1 END
		LIMIT 1
	`, organizationID, email, suffixes).Scan(&reason)
	if err == pgx.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("check email suppression list: %w", err)
	}
	if reason == nil {
		return "", nil
	}
	return *reason, nil
}

// CampaignUnsubscribeURLs creates API-compatible unsubscribe URLs for a recipient.
func (r *Runner) CampaignUnsubscribeURLs(organizationID, email string) (string, string, error) {
	secret := []byte(r.config.EmailUnsubscribeSecret)
	if len(secret) == 0 {
		mac := hmac.New(sha256.New, []byte(r.config.AccessTokenSecret))
		_, _ = mac.Write([]byte("email-unsubscribe-v1"))
		secret = mac.Sum(nil)
	}
	claims, err := json.Marshal(struct {
		Email string `json:"email"`
		Org   string `json:"org"`
	}{Email: email, Org: organizationID})
	if err != nil {
		return "", "", fmt.Errorf("encode unsubscribe claims: %w", err)
	}
	payload := base64.RawURLEncoding.EncodeToString(claims)
	signed := "v1." + payload
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(signed))
	token := signed + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	origin := strings.TrimRight(strings.TrimSpace(r.config.FrontendURL), "/")
	if origin == "" {
		return "", "", fmt.Errorf("FRONTEND_URL is not configured")
	}
	build := func(path string) string {
		return origin + path + "?token=" + url.QueryEscape(token)
	}
	return build("/unsubscribe"), build("/unsubscribe/one-click"), nil
}

func appendUnsubscribeText(body, unsubscribeURL string) string {
	return strings.TrimRight(body, " \t\r\n") + "\n\n--\nTo stop receiving emails, use this link:\nUnsubscribe: " + unsubscribeURL
}

func appendUnsubscribeHTML(body, unsubscribeURL string) string {
	return body + "\n<hr><p style=\"font-size:12px;color:#666\">To stop receiving emails, " +
		"<a href=\"" + html.EscapeString(unsubscribeURL) + "\">Unsubscribe</a>.</p>"
}

func htmlToPlainText(value string) string {
	value = htmlScriptsAndStyles.ReplaceAllString(value, " ")
	value = htmlBlockElements.ReplaceAllString(value, "\n")
	value = htmlTags.ReplaceAllString(value, " ")
	value = html.UnescapeString(value)
	lines := strings.Split(value, "\n")
	var cleaned []string
	for _, line := range lines {
		if text := strings.Join(strings.Fields(line), " "); text != "" {
			cleaned = append(cleaned, text)
		}
	}
	return strings.Join(cleaned, "\n")
}

func nullableValue[T any](value *T) any {
	if value == nil {
		return nil
	}
	return *value
}

func stringOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func splitName(value any) (any, any) {
	name, ok := value.(string)
	if !ok || strings.TrimSpace(name) == "" {
		return nil, nil
	}
	parts := strings.Fields(name)
	if len(parts) == 1 {
		return parts[0], nil
	}
	return parts[0], strings.Join(parts[1:], " ")
}

func (r *Runner) persistCampaignDelivery(
	ctx context.Context,
	recipientID string,
	item campaignDelivery,
	toEmail, messageID, threadID string,
	followUps []followUpStep,
) error {
	tx, err := r.database.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin campaign delivery persistence: %w", err)
	}
	defer tx.Rollback(ctx)
	now := time.Now().UTC()
	if _, err := tx.Exec(ctx, `
		INSERT INTO email_campaign_deliveries (
			id, org_id, campaign_id, recipient_id, gmail_account_id, step_index,
			to_email, gmail_message_id, gmail_thread_id, sent_at
		) VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, item.orgID, item.campaignID, recipientID, item.accountID, item.currentStep,
		toEmail, messageID, threadID, now); err != nil {
		return fmt.Errorf("save campaign delivery record: %w", err)
	}
	nextStep := item.currentStep + 1
	status := "sent"
	nextScheduled := now
	if nextStep <= len(followUps) {
		delay := followUps[nextStep-1].DelayDays
		if delay < 1 || delay > 365 {
			return fmt.Errorf("campaign follow-up delay is invalid")
		}
		var timezone string
		var dailyLimit, startHour, endHour int
		if err := tx.QueryRow(ctx, `
			SELECT timezone, daily_limit_per_account, send_window_start_hour, send_window_end_hour
			FROM email_campaigns WHERE id = $1
		`, item.campaignID).Scan(&timezone, &dailyLimit, &startHour, &endHour); err != nil {
			return fmt.Errorf("load campaign schedule: %w", err)
		}
		slot, err := campaignAccountSlot(
			ctx, tx, item.campaignID, item.accountID, timezone, dailyLimit,
			startHour, endHour, now.AddDate(0, 0, delay),
		)
		if err != nil {
			return err
		}
		nextScheduled = slot
		status = "pending"
	}
	if _, err := tx.Exec(ctx, `
		UPDATE email_campaign_recipients
		SET status = $2, to_email = $3, gmail_message_id = $4,
		    gmail_thread_id = $5, error_message = NULL, sent_at = $6,
		    updated_at = $6, sent_count = sent_count + 1, current_step = $7,
		    scheduled_at = $8
		WHERE id = $1 AND status = 'processing'
	`, recipientID, status, toEmail, messageID, threadID, now, nextStep, nextScheduled); err != nil {
		return fmt.Errorf("update campaign recipient after delivery: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE companies SET last_email_sent_at = $2
		WHERE id = $1 AND organization_id = $3
	`, item.companyID, now, item.orgID); err != nil {
		return fmt.Errorf("update company last email timestamp: %w", err)
	}
	if err := completeCampaignInTx(ctx, tx, item.campaignID, now); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit campaign delivery: %w", err)
	}
	return nil
}
