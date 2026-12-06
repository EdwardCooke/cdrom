package agent

// The agent's INCARNATION (F-31 §4, HA): a UUID that is the agent's PERSISTENT
// IDENTITY across restarts. It is the HOLDER of the name's shared lease in
// the Database service — the arbiter of name exclusivity that spans every API
// pod. Persistence is what makes the fast-autorestart case work: a crash-
// restarted agent re-acquires ITS OWN lease instantly (the lease CAS matches
// its holder), while a true twin (a different machine, hence a different
// incarnation) is refused fleet-wide. Without persistence every restart would
// mint a fresh holder and lose the lease war to a lucky rival.
//
// Storage: a single-line file (default: beside the agent's credential file,
// "<credfile>.incarnation"; overridable via incarnation_file /
// CDROM_AGENT_INCARNATION_FILE). The file is the agent's private state —
// copying it to another machine is COPYING the identity (lawful only for the
// same logical agent relocated; cloning it to a twin defeats the protection,
// exactly as copying the credential file does — the doctrine is policy, not
// cryptography).

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LoadOrCreateIncarnation reads the incarnation from path, minting and
// persisting a fresh one when the file is absent or unparsable. The file is
// written 0600 (private state, like the credential file). A parent directory
// that does not exist is CREATED (the default location is derived from the
// credential file's directory, which exists by boot contract).
func LoadOrCreateIncarnation(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err == nil {
		val := strings.TrimSpace(string(data))
		if isValidIncarnation(val) {
			return val, nil
		}
		// Corrupted content: re-mint (loudly — the old value is discarded).
		fmt.Fprintf(os.Stderr, "warning: agent incarnation file %s is unparsable; minting a fresh incarnation\n", path)
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("agent: read incarnation file %s: %w", path, err)
	}
	val, err := mintIncarnation()
	if err != nil {
		return "", err
	}
	if dir := filepath.Dir(path); dir != "." && dir != "/" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", fmt.Errorf("agent: create incarnation dir %s: %w", dir, err)
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(val+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("agent: write incarnation file %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return "", fmt.Errorf("agent: persist incarnation file %s: %w", path, err)
	}
	return val, nil
}

// mintIncarnation coins a fresh incarnation: 16 random hex bytes (uuid-like,
// no dependency on a uuid library — the value is an opaque holder id).
func mintIncarnation() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("agent: mint incarnation: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// isValidIncarnation reports whether val is a well-formed incarnation
// (32 lowercase hex chars). Anything else is treated as corrupted.
func isValidIncarnation(val string) bool {
	if len(val) != 32 {
		return false
	}
	for i := 0; i < len(val); i++ {
		c := val[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// DefaultIncarnationPath derives the incarnation file location from the
// credential file ("<credfile>.incarnation") — colocated so an operator who
// relocates the agent copies both.
func DefaultIncarnationPath(credFile string) string {
	return credFile + ".incarnation"
}
