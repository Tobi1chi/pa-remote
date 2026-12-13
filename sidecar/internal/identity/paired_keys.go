package identity

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// PairedKeyStore persists the Noise IK static X25519 public key bound to each
// paired mobile deviceId during QR pairing (POST /pa-app/pair -> 200).
type PairedKeyStore struct {
	path string
	mu   sync.RWMutex
	keys map[string]string // deviceId -> rawurl base64 X25519 public key
}

func LoadPairedKeys(stateDir string) *PairedKeyStore {
	p := filepath.Join(stateDir, "paired_keys.json")
	store := &PairedKeyStore{
		path: p,
		keys: make(map[string]string),
	}
	raw, err := os.ReadFile(p)
	if err == nil {
		var saved map[string]string
		if json.Unmarshal(raw, &saved) == nil && saved != nil {
			store.keys = saved
		}
	}
	return store
}

// Pin binds deviceId to pubKeyBase64 and flushes atomically (0600).
func (s *PairedKeyStore) Pin(deviceID, pubKeyBase64 string) error {
	if deviceID == "" || pubKeyBase64 == "" {
		return nil
	}
	s.mu.Lock()
	s.keys[deviceID] = pubKeyBase64
	err := s.flushLocked()
	s.mu.Unlock()
	return err
}

// Delete removes any pinned static key for deviceID (called on device revoke).
func (s *PairedKeyStore) Delete(deviceID string) error {
	if deviceID == "" {
		return nil
	}
	s.mu.Lock()
	if _, ok := s.keys[deviceID]; !ok {
		s.mu.Unlock()
		return nil
	}
	delete(s.keys, deviceID)
	err := s.flushLocked()
	s.mu.Unlock()
	return err
}

// Verify returns true if deviceID has no pinned key yet, or if its pinned key
// matches pubKeyBase64 exactly.
func (s *PairedKeyStore) Verify(deviceID, pubKeyBase64 string) bool {
	if deviceID == "" {
		return true
	}
	s.mu.RLock()
	pinned, ok := s.keys[deviceID]
	s.mu.RUnlock()
	if !ok {
		return true
	}
	return pinned == pubKeyBase64
}

// PinnedKey returns the pinned public key for deviceID if present.
func (s *PairedKeyStore) PinnedKey(deviceID string) (string, bool) {
	s.mu.RLock()
	k, ok := s.keys[deviceID]
	s.mu.RUnlock()
	return k, ok
}

func (s *PairedKeyStore) flushLocked() error {
	encoded, err := json.MarshalIndent(s.keys, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, encoded, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
