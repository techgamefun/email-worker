package worker

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/http"
	"net/mail"
	"net/textproto"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/net/idna"
)

const gmailAPIBaseURL = "https://gmail.googleapis.com/gmail/v1/users/me"

type gmailHTTPError struct {
	statusCode int
}

func (e *gmailHTTPError) Error() string {
	return fmt.Sprintf("Gmail API returned HTTP %d", e.statusCode)
}

var (
	emailPattern       = regexp.MustCompile(`(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}`)
	htmlIgnoredPattern = regexp.MustCompile(`(?is)<(script|style)\b[^>]*>.*?</(script|style)\s*>`)
	htmlBlockPattern   = regexp.MustCompile(`(?i)</?(address|article|blockquote|br|div|h[1-4]|li|p|pre|section|tr)\b[^>]*>`)
	bounceTerms        = []string{
		"delivery status notification",
		"delivery failed",
		"undelivered mail",
		"recipient address rejected",
		"user unknown",
		"permanent failure",
		"5.1.0",
		"5.1.1",
		"5.2.1",
	}
	htmlTagPattern = regexp.MustCompile(`<[^>]*>`)
)

type cachedGmailToken struct {
	value     string
	expiresAt time.Time
}

type gmailTokenCache struct {
	mu     sync.Mutex
	tokens map[string]cachedGmailToken
}

func newGmailTokenCache() *gmailTokenCache {
	return &gmailTokenCache{tokens: make(map[string]cachedGmailToken)}
}

func (c *gmailTokenCache) get(ctx context.Context, runner *Runner, accountID, encrypted string) (string, error) {
	c.mu.Lock()
	cached, ok := c.tokens[accountID]
	c.mu.Unlock()
	if ok && time.Until(cached.expiresAt) > time.Minute {
		return cached.value, nil
	}

	refreshToken, err := DecryptFernet(runner.config.GmailTokenEncryptionKey, encrypted)
	if err != nil {
		return "", err
	}
	form := url.Values{
		"client_id":     {runner.config.GoogleOAuthClientID},
		"client_secret": {runner.config.GoogleOAuthClientSecret},
		"refresh_token": {refreshToken},
		"grant_type":    {"refresh_token"},
	}
	request, err := http.NewRequestWithContext(ctx, "POST", "https://oauth2.googleapis.com/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.ContentLength = int64(len(form.Encode()))
	response, err := runner.httpClient.Do(request)
	if err != nil {
		return "", fmt.Errorf("refresh Gmail access token: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("refresh Gmail access token returned HTTP %d", response.StatusCode)
	}
	var result struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&result); err != nil {
		return "", fmt.Errorf("decode Gmail access token response: %w", err)
	}
	if result.AccessToken == "" || result.ExpiresIn <= 0 {
		return "", fmt.Errorf("Google returned an invalid Gmail access token")
	}
	c.mu.Lock()
	c.tokens[accountID] = cachedGmailToken{
		value:     result.AccessToken,
		expiresAt: time.Now().Add(time.Duration(result.ExpiresIn) * time.Second),
	}
	c.mu.Unlock()
	return result.AccessToken, nil
}

type gmailAPI struct {
	client      httpDoer
	accessToken string
}

type httpDoer interface {
	Do(*http.Request) (*http.Response, error)
}

func (r *Runner) gmailClient(ctx context.Context, accountID, encryptedToken string) (*gmailAPI, error) {
	token, err := r.gmailTokens.get(ctx, r, accountID, encryptedToken)
	if err != nil {
		return nil, err
	}
	return &gmailAPI{client: r.httpClient, accessToken: token}, nil
}

func (g *gmailAPI) request(ctx context.Context, method, path string, body any, result any) error {
	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode Gmail API request: %w", err)
		}
		requestBody = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, gmailAPIBaseURL+path, requestBody)
	if err != nil {
		return fmt.Errorf("create Gmail API request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+g.accessToken)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := g.client.Do(request)
	if err != nil {
		return fmt.Errorf("Gmail API request failed: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &gmailHTTPError{statusCode: response.StatusCode}
	}
	if result == nil {
		_, err := io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
		return err
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 16<<20)).Decode(result); err != nil {
		return fmt.Errorf("decode Gmail API response: %w", err)
	}
	return nil
}

// DecryptFernet decrypts a saved refresh token using the API's Fernet key.
func DecryptFernet(encodedKey, encodedToken string) (string, error) {
	key, err := base64.URLEncoding.DecodeString(encodedKey)
	if err != nil || len(key) != 32 {
		return "", fmt.Errorf("GMAIL_TOKEN_ENCRYPTION_KEY is invalid")
	}
	token, err := base64.URLEncoding.DecodeString(encodedToken)
	if err != nil || len(token) < 1+8+aes.BlockSize+aes.BlockSize+sha256.Size {
		return "", fmt.Errorf("saved Gmail refresh token cannot be decrypted")
	}
	dataEnd := len(token) - sha256.Size
	mac := hmac.New(sha256.New, key[:16])
	_, _ = mac.Write(token[:dataEnd])
	if !hmac.Equal(token[dataEnd:], mac.Sum(nil)) || token[0] != 0x80 {
		return "", fmt.Errorf("saved Gmail refresh token cannot be decrypted")
	}
	ivStart := 1 + 8
	ciphertext := token[ivStart+aes.BlockSize : dataEnd]
	if len(ciphertext) == 0 || len(ciphertext)%aes.BlockSize != 0 {
		return "", fmt.Errorf("saved Gmail refresh token cannot be decrypted")
	}
	block, err := aes.NewCipher(key[16:])
	if err != nil {
		return "", fmt.Errorf("initialize Gmail token decryption: %w", err)
	}
	plaintext := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, token[ivStart:ivStart+aes.BlockSize]).CryptBlocks(plaintext, ciphertext)
	padding := int(plaintext[len(plaintext)-1])
	if padding == 0 || padding > aes.BlockSize || padding > len(plaintext) {
		return "", fmt.Errorf("saved Gmail refresh token cannot be decrypted")
	}
	for _, value := range plaintext[len(plaintext)-padding:] {
		if int(value) != padding {
			return "", fmt.Errorf("saved Gmail refresh token cannot be decrypted")
		}
	}
	return string(plaintext[:len(plaintext)-padding]), nil
}

func (r *Runner) claimDueGmailAccount(ctx context.Context) (string, error) {
	tx, err := r.database.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin Gmail monitor claim: %w", err)
	}
	defer tx.Rollback(ctx)
	var accountID, organizationID, userID, email, role *string
	err = tx.QueryRow(ctx, `
		SELECT a.id::text, a.org_id::text, u.id::text, u.email, m.role
		FROM connected_gmail_accounts a
		LEFT JOIN LATERAL (
			SELECT u.id, u.email, m.role
			FROM user_gmail_assignments ga
			JOIN users u ON u.id = ga.user_id AND u.is_active = true
			JOIN organization_memberships m
			  ON m.user_id = u.id AND m.organization_id = a.org_id AND m.is_active = true
			WHERE ga.gmail_account_id = a.id AND ga.org_id = a.org_id
			ORDER BY m.role DESC, u.email
			LIMIT 1
		) u ON true
		LEFT JOIN organization_memberships m ON m.user_id = u.id AND m.organization_id = a.org_id
		WHERE a.last_monitor_at IS NULL OR a.last_monitor_at <= now() - $1::interval
		ORDER BY a.last_monitor_at NULLS FIRST
		LIMIT 1
		FOR UPDATE OF a SKIP LOCKED
	`, fmt.Sprintf("%f seconds", r.config.EmailMonitorInterval.Seconds())).Scan(
		&accountID, &organizationID, &userID, &email, &role,
	)
	if err == pgx.ErrNoRows {
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit Gmail monitor claim: %w", err)
		}
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find due Gmail account: %w", err)
	}
	now := time.Now().UTC()
	if userID == nil {
		_, err = tx.Exec(ctx, `
			UPDATE connected_gmail_accounts
			SET last_monitor_at = $2, last_monitor_error = 'No active user is assigned to this Gmail account.'
			WHERE id = $1
		`, *accountID, now)
		if err != nil {
			return "", fmt.Errorf("record unassigned Gmail account: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return "", fmt.Errorf("commit unassigned Gmail account: %w", err)
		}
		return "", nil
	}
	_, err = tx.Exec(ctx, `
		UPDATE connected_gmail_accounts
		SET last_monitor_at = $2, last_monitor_error = NULL
		WHERE id = $1
	`, *accountID, now)
	if err != nil {
		return "", fmt.Errorf("mark Gmail account for monitoring: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit Gmail monitor claim: %w", err)
	}
	return *accountID, nil
}

type gmailAccount struct {
	id                    string
	organizationID        string
	email                 string
	encryptedRefreshToken string
}

func (r *Runner) processGmailMonitor(ctx context.Context, accountID string) error {
	connection, err := r.database.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire Gmail monitor lock connection: %w", err)
	}
	var locked bool
	if err := connection.QueryRow(ctx, `
		SELECT pg_try_advisory_lock(hashtextextended($1, 0))
	`, "gmail-monitor:"+accountID).Scan(&locked); err != nil {
		connection.Release()
		return fmt.Errorf("acquire Gmail account monitor lock: %w", err)
	}
	if !locked {
		connection.Release()
		return nil
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, unlockErr := connection.Exec(unlockCtx, `
			SELECT pg_advisory_unlock(hashtextextended($1, 0))
		`, "gmail-monitor:"+accountID); unlockErr != nil {
			r.logger.Error("could not release Gmail monitor lock", "account_id", accountID, "error", unlockErr)
		}
		connection.Release()
	}()
	var account gmailAccount
	if err := r.database.QueryRow(ctx, `
		SELECT id::text, org_id::text, email_address, encrypted_refresh_token
		FROM connected_gmail_accounts WHERE id = $1
	`, accountID).Scan(&account.id, &account.organizationID, &account.email, &account.encryptedRefreshToken); err != nil {
		return fmt.Errorf("load Gmail account for monitoring: %w", err)
	}
	client, err := r.gmailClient(ctx, account.id, account.encryptedRefreshToken)
	if err == nil {
		err = r.detectReplies(ctx, client, account)
	}
	if err == nil {
		err = r.detectHardBounces(ctx, client, account)
	}
	if err != nil {
		detail := err.Error()
		if len(detail) > 1000 {
			detail = detail[:1000]
		}
		if _, saveErr := r.database.Exec(ctx, `
			UPDATE connected_gmail_accounts SET last_monitor_error = $2 WHERE id = $1
		`, account.id, detail); saveErr != nil {
			return fmt.Errorf("Gmail monitor failed (%v), and its error could not be saved: %w", err, saveErr)
		}
		r.logger.Warn("Gmail campaign monitor failed", "account_id", account.id, "error", err)
		return nil
	}
	_, err = r.database.Exec(ctx, `
		UPDATE connected_gmail_accounts SET last_monitor_error = NULL WHERE id = $1
	`, account.id)
	if err != nil {
		return fmt.Errorf("clear Gmail monitor error: %w", err)
	}
	return nil
}

type gmailMessage struct {
	ID           string    `json:"id"`
	ThreadID     string    `json:"threadId"`
	InternalDate string    `json:"internalDate"`
	Payload      gmailPart `json:"payload"`
}

type gmailPart struct {
	MimeType string        `json:"mimeType"`
	Headers  []gmailHeader `json:"headers"`
	Body     struct {
		Data string `json:"data"`
	} `json:"body"`
	Parts []gmailPart `json:"parts"`
}

type gmailHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

func (p gmailPart) header(name string) string {
	for _, header := range p.Headers {
		if strings.EqualFold(header.Name, name) {
			decoded, err := new(mime.WordDecoder).DecodeHeader(header.Value)
			if err == nil {
				return decoded
			}
			return header.Value
		}
	}
	return ""
}

func (r *Runner) detectReplies(ctx context.Context, client *gmailAPI, account gmailAccount) error {
	cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour)
	checkCutoff := time.Now().UTC().Add(-r.config.EmailMonitorInterval)
	rows, err := r.database.Query(ctx, `
		WITH candidates AS (
			SELECT r.id, r.campaign_id, r.to_email
			FROM email_campaign_recipients r
			WHERE r.org_id = $2 AND r.gmail_account_id = $1
			  AND (r.status = 'pending' OR (r.status = 'sent' AND r.sent_at >= $3))
			  AND r.current_step > 0 AND r.gmail_thread_id IS NOT NULL
			  AND (r.reply_checked_at IS NULL OR r.reply_checked_at <= $4)
			ORDER BY r.reply_checked_at NULLS FIRST, r.id
			LIMIT 500
		)
		SELECT c.id::text, c.campaign_id::text, c.to_email,
		       d.gmail_thread_id, d.sent_at
		FROM candidates c
		LEFT JOIN email_campaign_deliveries d
		  ON d.recipient_id = c.id AND d.gmail_account_id = $1
		ORDER BY c.id, d.step_index
	`, account.id, account.organizationID, cutoff, checkCutoff)
	if err != nil {
		return fmt.Errorf("load campaign recipients for reply monitoring: %w", err)
	}
	defer rows.Close()
	type delivery struct {
		threadID string
		sentAt   time.Time
	}
	type trackedRecipient struct {
		id         string
		campaignID string
		email      string
		deliveries []delivery
	}
	var recipients []*trackedRecipient
	byID := make(map[string]*trackedRecipient)
	for rows.Next() {
		var id, campaignID, email string
		var threadID *string
		var deliveryAt *time.Time
		if err := rows.Scan(&id, &campaignID, &email, &threadID, &deliveryAt); err != nil {
			return fmt.Errorf("read campaign reply candidate: %w", err)
		}
		item := byID[id]
		if item == nil {
			item = &trackedRecipient{id: id, campaignID: campaignID, email: email}
			byID[id] = item
			recipients = append(recipients, item)
		}
		if threadID != nil && deliveryAt != nil {
			item.deliveries = append(item.deliveries, delivery{threadID: *threadID, sentAt: deliveryAt.UTC()})
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate campaign reply candidates: %w", err)
	}
	for _, recipient := range recipients {
		foundReply := false
		for _, sent := range recipient.deliveries {
			var thread struct {
				Messages []gmailMessage `json:"messages"`
			}
			err := client.request(ctx, "GET", "/threads/"+url.PathEscape(sent.threadID)+"?format=full", nil, &thread)
			if err != nil {
				var responseError *gmailHTTPError
				if errors.As(err, &responseError) && responseError.statusCode == http.StatusNotFound {
					continue
				}
				return err
			}
			for _, message := range thread.Messages {
				millis, parseErr := strconv.ParseInt(message.InternalDate, 10, 64)
				if parseErr != nil {
					continue
				}
				receivedAt := time.UnixMilli(millis).UTC()
				if !receivedAt.After(sent.sentAt) || !messageFromRecipient(message.Payload, recipient.email) {
					continue
				}
				_, err = r.database.Exec(ctx, `
					UPDATE email_campaign_recipients
					SET status = 'replied', replied_at = $2, updated_at = now()
					WHERE id = $1 AND status IN ('pending', 'sent')
				`, recipient.id, receivedAt)
				if err != nil {
					return fmt.Errorf("record campaign reply: %w", err)
				}
				if err := r.maybeCompleteCampaign(ctx, recipient.campaignID); err != nil {
					return err
				}
				foundReply = true
				break
			}
			if foundReply {
				break
			}
		}
		if !foundReply {
			if _, err := r.database.Exec(ctx, `
				UPDATE email_campaign_recipients SET reply_checked_at = now(), updated_at = now()
				WHERE id = $1 AND status IN ('pending', 'sent')
			`, recipient.id); err != nil {
				return fmt.Errorf("update campaign reply check time: %w", err)
			}
		}
	}
	return nil
}

func messageFromRecipient(payload gmailPart, recipient string) bool {
	addresses, err := mail.ParseAddressList(payload.header("From"))
	if err != nil {
		return false
	}
	normalized, err := NormalizeEmail(recipient)
	if err != nil {
		return false
	}
	for _, address := range addresses {
		if parsed, parseErr := NormalizeEmail(address.Address); parseErr == nil && parsed == normalized {
			return true
		}
	}
	return false
}

func (r *Runner) detectHardBounces(ctx context.Context, client *gmailAPI, account gmailAccount) error {
	since := time.Now().UTC().Add(-30 * 24 * time.Hour)
	rows, err := r.database.Query(ctx, `
		SELECT DISTINCT r.id::text, r.campaign_id::text, lower(d.to_email)
		FROM email_campaign_deliveries d
		JOIN email_campaign_recipients r ON r.id = d.recipient_id
		WHERE d.org_id = $1 AND d.gmail_account_id = $2 AND d.sent_at >= $3
		  AND r.status IN ('pending', 'sent')
	`, account.organizationID, account.id, since)
	if err != nil {
		return fmt.Errorf("load campaign bounce candidates: %w", err)
	}
	type bounceTarget struct {
		id         string
		campaignID string
	}
	tracked := make(map[string][]bounceTarget)
	for rows.Next() {
		var id, campaignID, email string
		if err := rows.Scan(&id, &campaignID, &email); err != nil {
			rows.Close()
			return fmt.Errorf("read campaign bounce candidate: %w", err)
		}
		tracked[email] = append(tracked[email], bounceTarget{id: id, campaignID: campaignID})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate campaign bounce candidates: %w", err)
	}
	rows.Close()
	if len(tracked) == 0 {
		return nil
	}
	var listing struct {
		Messages []struct {
			ID string `json:"id"`
		} `json:"messages"`
	}
	query := url.Values{
		"q":          {"newer_than:30d {from:mailer-daemon from:postmaster}"},
		"maxResults": {"50"},
	}
	if err := client.request(ctx, "GET", "/messages?"+query.Encode(), nil, &listing); err != nil {
		return err
	}
	for _, item := range listing.Messages {
		if item.ID == "" {
			continue
		}
		var message gmailMessage
		if err := client.request(ctx, "GET", "/messages/"+url.PathEscape(item.ID)+"?format=full", nil, &message); err != nil {
			return err
		}
		report := strings.ToLower(message.Payload.header("Subject") + "\n" + gmailMessageText(message.Payload))
		hardBounce := false
		for _, term := range bounceTerms {
			if strings.Contains(report, term) {
				hardBounce = true
				break
			}
		}
		if !hardBounce {
			continue
		}
		addresses := make(map[string]struct{})
		for _, match := range emailPattern.FindAllString(report, -1) {
			if normalized, normalizeErr := NormalizeEmail(match); normalizeErr == nil {
				addresses[normalized] = struct{}{}
			}
		}
		for address := range addresses {
			for _, target := range tracked[address] {
				now := time.Now().UTC()
				tag, err := r.database.Exec(ctx, `
					UPDATE email_campaign_recipients
					SET status = 'bounced', bounced_at = $2,
						error_message = 'A hard-bounce notification was received.',
						updated_at = $2
					WHERE id = $1 AND status IN ('pending', 'sent')
				`, target.id, now)
				if err != nil {
					return fmt.Errorf("record campaign bounce: %w", err)
				}
				if tag.RowsAffected() == 0 {
					continue
				}
				if _, err := r.database.Exec(ctx, `
					INSERT INTO suppressed_contacts (
						id, organization_id, target_type, normalized_value,
						reason, global_dnc, created_at
					) VALUES (gen_random_uuid(), $1, 'email', $2, 'hard_bounce', true, now())
					ON CONFLICT (organization_id, target_type, normalized_value, reason) DO NOTHING
				`, account.organizationID, address); err != nil {
					return fmt.Errorf("add bounced address to suppression list: %w", err)
				}
				if err := r.maybeCompleteCampaign(ctx, target.campaignID); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func gmailMessageText(payload gmailPart) string {
	var plain, htmlBody []string
	pending := []gmailPart{payload}
	for len(pending) > 0 {
		part := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		pending = append(pending, part.Parts...)
		if part.Body.Data == "" {
			continue
		}
		data, err := base64.RawURLEncoding.DecodeString(part.Body.Data)
		if err != nil {
			data, err = base64.URLEncoding.DecodeString(part.Body.Data)
			if err != nil {
				continue
			}
		}
		if part.MimeType == "text/plain" {
			plain = append(plain, string(data))
		} else if part.MimeType == "text/html" {
			htmlBody = append(htmlBody, string(data))
		}
	}
	if len(plain) > 0 {
		return strings.Join(plain, "\n")
	}
	joined := strings.Join(htmlBody, "\n")
	joined = htmlIgnoredPattern.ReplaceAllString(joined, " ")
	joined = htmlBlockPattern.ReplaceAllString(joined, "\n")
	joined = htmlTagPattern.ReplaceAllString(joined, " ")
	return html.UnescapeString(joined)
}

// NormalizeEmail validates and canonicalizes an email address.
func NormalizeEmail(value string) (string, error) {
	address, err := mail.ParseAddress(strings.TrimSpace(value))
	if err != nil {
		return "", fmt.Errorf("invalid email address")
	}
	parts := strings.Split(address.Address, "@")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", fmt.Errorf("invalid email address")
	}
	domain, err := idna.Lookup.ToASCII(strings.TrimSuffix(parts[1], "."))
	if err != nil {
		return "", fmt.Errorf("invalid email address")
	}
	parts[1] = strings.ToLower(domain)
	return strings.ToLower(parts[0]) + "@" + parts[1], nil
}

func verifyEmailMX(ctx context.Context, email string) (string, error) {
	normalized, err := NormalizeEmail(email)
	if err != nil {
		return "invalid", nil
	}
	domain := normalized[strings.LastIndexByte(normalized, '@')+1:]
	resolver := net.Resolver{}
	mx, err := resolver.LookupMX(ctx, domain)
	if err == nil && len(mx) > 0 {
		allNull := true
		for _, record := range mx {
			if record.Host != "." {
				allNull = false
			}
		}
		if allNull {
			return "no_mx", nil
		}
		return "valid", nil
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
		if mx != nil {
			return "no_mx", nil
		}
	} else if err != nil {
		return "dns_error", err
	}
	if _, lookupErr := resolver.LookupIPAddr(ctx, domain); lookupErr == nil {
		return "valid", nil
	} else if errors.As(lookupErr, &dnsErr) && dnsErr.IsNotFound {
		return "no_mx", nil
	} else {
		return "dns_error", lookupErr
	}
}

// NewCampaignMessage creates the MIME message sent through Gmail.
func NewCampaignMessage(from, to, subject, plainBody, htmlBody, unsubscribeURL, oneClickURL string) (string, error) {
	var output bytes.Buffer
	writer := multipart.NewWriter(&output)
	boundary := writer.Boundary()
	for _, part := range []struct {
		contentType string
		body        string
	}{
		{contentType: "text/plain; charset=UTF-8", body: plainBody},
		{contentType: "text/html; charset=UTF-8", body: htmlBody},
	} {
		header := make(textproto.MIMEHeader)
		header.Set("Content-Type", part.contentType)
		header.Set("Content-Transfer-Encoding", "quoted-printable")
		partWriter, err := writer.CreatePart(header)
		if err != nil {
			return "", fmt.Errorf("create campaign email MIME part: %w", err)
		}
		encoded := quotedprintable.NewWriter(partWriter)
		if _, err := io.WriteString(encoded, part.body); err != nil {
			return "", fmt.Errorf("encode campaign email body: %w", err)
		}
		if err := encoded.Close(); err != nil {
			return "", fmt.Errorf("finish campaign email body: %w", err)
		}
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	for name, value := range map[string]string{"From": from, "To": to, "Subject": subject} {
		if strings.ContainsAny(value, "\r\n") {
			return "", fmt.Errorf("email %s contains a line break", name)
		}
	}
	var message bytes.Buffer
	_, _ = fmt.Fprintf(&message, "From: %s\r\n", from)
	_, _ = fmt.Fprintf(&message, "To: %s\r\n", to)
	_, _ = fmt.Fprintf(&message, "Subject: %s\r\n", mime.QEncoding.Encode("utf-8", subject))
	_, _ = fmt.Fprintf(&message, "MIME-Version: 1.0\r\n")
	_, _ = fmt.Fprintf(&message, "Content-Type: multipart/alternative; boundary=%q\r\n", boundary)
	_, _ = fmt.Fprintf(&message, "List-Unsubscribe: <%s>\r\n", oneClickURL)
	_, _ = fmt.Fprintf(&message, "List-Unsubscribe-Post: List-Unsubscribe=One-Click\r\n")
	_, _ = fmt.Fprintf(&message, "\r\n%s", output.String())
	return base64.RawURLEncoding.EncodeToString(message.Bytes()), nil
}
