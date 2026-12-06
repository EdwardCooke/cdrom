package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	xssh "golang.org/x/crypto/ssh"
)

// ---------------------------------------------------------------------------
// Structured API errors
// ---------------------------------------------------------------------------
//
// Errors are returned as a JSON envelope: {"error": <message>, "code": <code>}.
// The `code` is a stable, machine-readable identifier (the future i18n key);
// the `message` is the human-readable text shown to the user. Callers that
// only read `error` keep working unchanged; an i18n layer can later translate
// `code` and ignore `message`.

// apiError is a structured error with a stable code and a human message.
type apiError struct {
	Code    string // stable machine-readable identifier (the i18n key)
	Message string // human-readable text
}

func (e *apiError) Error() string { return e.Message }

// newAPIError builds an *apiError.
func newAPIError(code, message string) *apiError {
	return &apiError{Code: code, Message: message}
}

// writeAPIError renders an *apiError as the JSON error envelope.
func writeAPIError(w http.ResponseWriter, code int, err *apiError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Message, "code": err.Code})
}

// validatePrivateKey checks that a git-ssh credential's private key parses as
// an SSH private key (the same library family the source-fetcher's git-ssh
// client uses), so a malformed or unsupported key is rejected at save time
// instead of failing at fetch time. An empty key is allowed (an update may
// leave the stored key untouched); a non-empty key must parse. The returned
// error carries a stable code for the UI / a future i18n layer.
func validatePrivateKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return nil
	}
	_, err := xssh.ParsePrivateKey([]byte(key))
	if err == nil {
		return nil
	}
	// Map the underlying ssh parse failure onto a friendly, coded message.
	// x/crypto/ssh returns a typed PassphraseMissingError for encrypted keys
	// and plain errors ("ssh: no key found", etc.) for malformed input.
	var passphraseErr *xssh.PassphraseMissingError
	switch {
	case errors.As(err, &passphraseErr):
		return newAPIError("ssh_key_passphrase", "The private key is passphrase-protected; encrypted keys are not supported.")
	case strings.Contains(err.Error(), "no key found"):
		return newAPIError("ssh_key_malformed", "That file does not contain a valid SSH private key. Upload a PEM file that starts with -----BEGIN ... PRIVATE KEY----- and ends with -----END ... PRIVATE KEY-----.")
	default:
		return newAPIError("ssh_key_invalid", "The private key is not valid. Upload a complete SSH private key in PEM format.")
	}
}
