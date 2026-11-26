package tests

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/mail"
	"strings"
	"testing"

	worker "email-worker/internal/worker"
)

func TestRenderCampaignTemplateSupportsJinjaDefaultAndAutoescape(t *testing.T) {
	context := map[string]any{
		"contact": map[string]any{"first_name": "<Sam & Co>"},
	}
	subject, err := worker.RenderCampaignTemplate(
		"Hello {{ contact.first_name | default('there') }}",
		context,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if subject != "Hello <Sam & Co>" {
		t.Fatalf("subject = %q", subject)
	}
	body, err := worker.RenderCampaignTemplate(
		"<p>Hello {{ contact.first_name | default('there') }}</p>",
		context,
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if body != "<p>Hello &lt;Sam &amp; Co&gt;</p>" {
		t.Fatalf("body = %q", body)
	}
}

func TestRenderCampaignTemplateRejectsSafeFilter(t *testing.T) {
	_, err := worker.RenderCampaignTemplate(
		"{{ contact.first_name | safe }}",
		map[string]any{"contact": map[string]any{"first_name": "Sam"}},
		true,
	)
	if err == nil {
		t.Fatal("expected the safe filter to be rejected")
	}
}

func TestRenderCampaignTemplateDefaultHandlesEmptyAndMissingValues(t *testing.T) {
	for _, context := range []map[string]any{
		{"contact": map[string]any{"first_name": ""}},
		{"contact": map[string]any{}},
	} {
		rendered, err := worker.RenderCampaignTemplate(
			"{{ contact.first_name | default('there') }}",
			context,
			false,
		)
		if err != nil {
			t.Fatal(err)
		}
		if rendered != "there" {
			t.Fatalf("rendered = %q, want default value", rendered)
		}
	}
}

func TestDecryptFernet(t *testing.T) {
	keyBytes := []byte("0123456789abcdef0123456789abcdef")
	encodedKey := base64.URLEncoding.EncodeToString(keyBytes)
	const expected = "refresh-token-test"
	encodedToken := makeFernetTestToken(t, keyBytes, expected)
	actual, err := worker.DecryptFernet(encodedKey, encodedToken)
	if err != nil {
		t.Fatal(err)
	}
	if actual != expected {
		t.Fatalf("decrypted token = %q, want %q", actual, expected)
	}
	tampered := encodedToken[:len(encodedToken)-4] + "AAAA"
	if _, err := worker.DecryptFernet(encodedKey, tampered); err == nil {
		t.Fatal("expected a modified token to fail authentication")
	}
}

func TestNormalizeEmailUsesIDNADomain(t *testing.T) {
	got, err := worker.NormalizeEmail("User@bücher.example")
	if err != nil {
		t.Fatal(err)
	}
	if got != "user@xn--bcher-kva.example" {
		t.Fatalf("normalized email = %q", got)
	}
}

func TestCampaignMessageIncludesOneClickUnsubscribeHeaders(t *testing.T) {
	raw, err := worker.NewCampaignMessage(
		"sender@example.com",
		"recipient@example.com",
		"Hello",
		"Plain body",
		"<p>HTML body</p>",
		"https://app.example/unsubscribe?token=plain",
		"https://app.example/unsubscribe/one-click?token=one-click",
	)
	if err != nil {
		t.Fatal(err)
	}
	messageBytes, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		t.Fatal(err)
	}
	message, err := mail.ReadMessage(strings.NewReader(string(messageBytes)))
	if err != nil {
		t.Fatal(err)
	}
	if got := message.Header.Get("List-Unsubscribe"); got != "<https://app.example/unsubscribe/one-click?token=one-click>" {
		t.Fatalf("List-Unsubscribe = %q", got)
	}
	if got := message.Header.Get("List-Unsubscribe-Post"); got != "List-Unsubscribe=One-Click" {
		t.Fatalf("List-Unsubscribe-Post = %q", got)
	}
	if !strings.Contains(message.Header.Get("Content-Type"), "multipart/alternative") {
		t.Fatalf("Content-Type = %q", message.Header.Get("Content-Type"))
	}
}

func makeFernetTestToken(t *testing.T, key []byte, plaintext string) string {
	t.Helper()
	block, err := aes.NewCipher(key[16:])
	if err != nil {
		t.Fatal(err)
	}
	padding := aes.BlockSize - len(plaintext)%aes.BlockSize
	padded := append([]byte(plaintext), strings.Repeat(string(byte(padding)), padding)...)
	iv := []byte("0123456789abcdef")
	ciphertext := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)
	token := make([]byte, 1+8+len(iv)+len(ciphertext))
	token[0] = 0x80
	copy(token[9:], iv)
	copy(token[9+len(iv):], ciphertext)
	mac := hmac.New(sha256.New, key[:16])
	_, _ = mac.Write(token)
	token = append(token, mac.Sum(nil)...)
	return base64.URLEncoding.EncodeToString(token)
}

func TestCampaignUnsubscribeTokenClaimsMatchPythonShape(t *testing.T) {
	runner := worker.New(worker.Config{
		EmailUnsubscribeSecret: "test-unsubscribe-secret",
		FrontendURL:            "https://app.example",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	plain, oneClick, err := runner.CampaignUnsubscribeURLs(
		"00000000-0000-0000-0000-000000000001",
		"person@example.com",
	)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(plain, "https://app.example/unsubscribe?token=")
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != "v1" {
		t.Fatalf("unsubscribe token = %q", token)
	}
	claims, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]string
	if err := json.Unmarshal(claims, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["org"] != "00000000-0000-0000-0000-000000000001" || decoded["email"] != "person@example.com" {
		t.Fatalf("unsubscribe claims = %#v", decoded)
	}
	if !strings.HasPrefix(oneClick, "https://app.example/unsubscribe/one-click?token=") {
		t.Fatalf("one-click URL = %q", oneClick)
	}
}
