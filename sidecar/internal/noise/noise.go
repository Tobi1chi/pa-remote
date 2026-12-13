package noise

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"

	flynn "github.com/flynn/noise"
)

// Prologue binds every Noise IK handshake strictly to the pa-remote v1 protocol.
var Prologue = []byte("pa-remote-v1")

// CipherSuite is Noise_IK_25519_ChaChaPoly_SHA256 (aligned with ds-harness-remote & GT-02).
var CipherSuite = flynn.NewCipherSuite(flynn.DH25519, flynn.CipherChaChaPoly, flynn.HashSHA256)

// Session is a post-handshake bidirectional AEAD Noise IK transport session.
type Session struct {
	sendMu     sync.Mutex
	recvMu     sync.Mutex
	sendCS     *flynn.CipherState
	recvCS     *flynn.CipherState
	peerStatic []byte
}

// PeerStaticPublicKey returns the authenticated 32-byte X25519 static public key of the remote peer.
func (s *Session) PeerStaticPublicKey() []byte {
	out := make([]byte, len(s.peerStatic))
	copy(out, s.peerStatic)
	return out
}

// PeerStaticBase64 returns the base64url (unpadded) peer static public key.
func (s *Session) PeerStaticBase64() string {
	return base64.RawURLEncoding.EncodeToString(s.peerStatic)
}

// Encrypt encrypts one transport frame with the outbound ChaCha20-Poly1305 cipher state.
func (s *Session) Encrypt(plaintext []byte) ([]byte, error) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.sendCS == nil {
		return nil, errors.New("noise send cipher not initialized")
	}
	return s.sendCS.Encrypt(nil, nil, plaintext)
}

// Decrypt decrypts one transport frame with the inbound ChaCha20-Poly1305 cipher state.
func (s *Session) Decrypt(ciphertext []byte) ([]byte, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	if s.recvCS == nil {
		return nil, errors.New("noise recv cipher not initialized")
	}
	return s.recvCS.Decrypt(nil, nil, ciphertext)
}

// ResponderHandshake processes an initiator's Noise IK msg1 and produces msg2 plus the ready Session.
func ResponderHandshake(hostPriv, hostPub, msg1, respPayload []byte) (msg2 []byte, clientPayload []byte, sess *Session, err error) {
	hs, err := flynn.NewHandshakeState(flynn.Config{
		CipherSuite: CipherSuite,
		Random:      rand.Reader,
		Pattern:     flynn.HandshakeIK,
		Initiator:   false,
		Prologue:    Prologue,
		StaticKeypair: flynn.DHKey{
			Private: append([]byte(nil), hostPriv...),
			Public:  append([]byte(nil), hostPub...),
		},
	})
	if err != nil {
		return nil, nil, nil, err
	}

	clientPayload, _, _, err = hs.ReadMessage(nil, msg1)
	if err != nil {
		return nil, nil, nil, err
	}

	var csRecv, csSend *flynn.CipherState
	msg2, csRecv, csSend, err = hs.WriteMessage(nil, respPayload)
	if err != nil {
		return nil, nil, nil, err
	}
	// In Noise: first returned CipherState is initiator->responder, second is responder->initiator.
	peerPub := hs.PeerStatic()
	sess = &Session{
		recvCS:     csRecv,
		sendCS:     csSend,
		peerStatic: append([]byte(nil), peerPub...),
	}
	return msg2, clientPayload, sess, nil
}

// Initiator holds client-side Noise IK handshake state (used in tests and self-hosted tools).
type Initiator struct {
	hs *flynn.HandshakeState
}

// NewInitiator starts a Noise IK handshake targeting the pinned host static public key.
func NewInitiator(clientPriv, clientPub, hostPub []byte) (*Initiator, error) {
	hs, err := flynn.NewHandshakeState(flynn.Config{
		CipherSuite: CipherSuite,
		Random:      rand.Reader,
		Pattern:     flynn.HandshakeIK,
		Initiator:   true,
		Prologue:    Prologue,
		StaticKeypair: flynn.DHKey{
			Private: append([]byte(nil), clientPriv...),
			Public:  append([]byte(nil), clientPub...),
		},
		PeerStatic: append([]byte(nil), hostPub...),
	})
	if err != nil {
		return nil, err
	}
	return &Initiator{hs: hs}, nil
}

// WriteMsg1 creates the initial Noise IK handshake message.
func (i *Initiator) WriteMsg1(payload []byte) ([]byte, error) {
	msg1, _, _, err := i.hs.WriteMessage(nil, payload)
	return msg1, err
}

// ReadMsg2 finishes the Noise IK handshake and returns the responder payload and transport Session.
func (i *Initiator) ReadMsg2(msg2 []byte) ([]byte, *Session, error) {
	payload, csSend, csRecv, err := i.hs.ReadMessage(nil, msg2)
	if err != nil {
		return nil, nil, err
	}
	peerPub := i.hs.PeerStatic()
	return payload, &Session{
		sendCS:     csSend,
		recvCS:     csRecv,
		peerStatic: append([]byte(nil), peerPub...),
	}, nil
}
