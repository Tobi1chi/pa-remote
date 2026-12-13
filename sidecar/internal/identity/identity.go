package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/crypto/curve25519"
)

const roomSalt = "pa-remote-room-v1"

// Identity holds the persistent host Noise static X25519 keypair and pinned LAN TLS certificate.
type Identity struct {
	PrivateKey      []byte // 32-byte X25519 private key
	PublicKey       []byte // 32-byte X25519 public key
	TLSCert         tls.Certificate
	CertFingerprint string // lowercase hex SHA-256 of DER cert
}

type persistedKey struct {
	PrivateKey string `json:"privateKey"`
	PublicKey  string `json:"publicKey"`
}

// LoadOrCreate loads or generates the persistent host identity inside stateDir.
func LoadOrCreate(stateDir string) (*Identity, error) {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(stateDir, 0o700)

	priv, pub, err := loadOrCreateX25519(filepath.Join(stateDir, "host.key"))
	if err != nil {
		return nil, err
	}
	cert, fp, err := loadOrCreateTLSCert(filepath.Join(stateDir, "lan-tls.crt"), filepath.Join(stateDir, "lan-tls.key"))
	if err != nil {
		return nil, err
	}
	return &Identity{
		PrivateKey:      priv,
		PublicKey:       pub,
		TLSCert:         cert,
		CertFingerprint: fp,
	}, nil
}

func loadOrCreateX25519(path string) ([]byte, []byte, error) {
	raw, err := os.ReadFile(path)
	if err == nil {
		var saved persistedKey
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, nil, err
		}
		priv, err1 := base64.RawURLEncoding.DecodeString(saved.PrivateKey)
		pub, err2 := base64.RawURLEncoding.DecodeString(saved.PublicKey)
		if err1 != nil || err2 != nil || len(priv) != 32 || len(pub) != 32 {
			return nil, nil, errors.New("corrupt host.key")
		}
		return priv, pub, nil
	}
	if !os.IsNotExist(err) {
		return nil, nil, err
	}

	priv := make([]byte, 32)
	if _, err := rand.Read(priv); err != nil {
		return nil, nil, err
	}
	pub, err := curve25519.X25519(priv, curve25519.Basepoint)
	if err != nil {
		return nil, nil, err
	}
	saved := persistedKey{
		PrivateKey: base64.RawURLEncoding.EncodeToString(priv),
		PublicKey:  base64.RawURLEncoding.EncodeToString(pub),
	}
	encoded, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return nil, nil, err
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		return nil, nil, err
	}
	return priv, pub, nil
}

func loadOrCreateTLSCert(certPath, keyPath string) (tls.Certificate, string, error) {
	if cert, err := tls.LoadX509KeyPair(certPath, keyPath); err == nil && len(cert.Certificate) > 0 {
		if parsed, err := x509.ParseCertificate(cert.Certificate[0]); err == nil && time.Now().Add(30*24*time.Hour).Before(parsed.NotAfter) {
			sum := sha256.Sum256(cert.Certificate[0])
			return cert, hex.EncodeToString(sum[:]), nil
		}
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, "", err
	}

	ips := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	for _, lan := range DetectLanIPs() {
		if ip := net.ParseIP(lan); ip != nil {
			ips = append(ips, ip)
		}
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "pa-remote-host"},
		NotBefore:    time.Now().Add(-5 * time.Minute),
		NotAfter:     time.Now().Add(3650 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  ips,
		DNSNames:     []string{"localhost", "pa-remote.local"},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, "", err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		return tls.Certificate{}, "", err
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return tls.Certificate{}, "", err
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	sum := sha256.Sum256(der)
	return cert, hex.EncodeToString(sum[:]), nil
}

// PublicKeyBase64 returns the base64url (unpadded) encoded 32-byte X25519 public key.
func (id *Identity) PublicKeyBase64() string {
	return base64.RawURLEncoding.EncodeToString(id.PublicKey)
}

// Fingerprint returns a short 16-char hex fingerprint of the host public key for display.
func (id *Identity) Fingerprint() string {
	sum := sha256.Sum256(id.PublicKey)
	return hex.EncodeToString(sum[:8])
}

// RoomID returns the anonymous relay room identifier derived from SHA-256(PK_host || salt).
func (id *Identity) RoomID() string {
	h := sha256.New()
	h.Write(id.PublicKey)
	h.Write([]byte(roomSalt))
	return hex.EncodeToString(h.Sum(nil))
}

// DetectLanIPs returns sorted private non-loopback IPv4 addresses suitable for LAN pairing.
func DetectLanIPs() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var ips []string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		nameLower := strings.ToLower(iface.Name)
		// Skip virtual tunnel/bridge interfaces when selecting default LAN candidates.
		if strings.HasPrefix(nameLower, "utun") || strings.HasPrefix(nameLower, "tun") ||
			strings.HasPrefix(nameLower, "tailscale") || strings.HasPrefix(nameLower, "docker") ||
			strings.HasPrefix(nameLower, "br-") || strings.HasPrefix(nameLower, "veth") {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}
			v4 := ipNet.IP.To4()
			if v4 == nil || v4.IsLoopback() || v4.IsLinkLocalUnicast() {
				continue
			}
			if !v4.IsPrivate() {
				continue
			}
			s := v4.String()
			if _, exists := seen[s]; !exists {
				seen[s] = struct{}{}
				ips = append(ips, s)
			}
		}
	}
	sort.Slice(ips, func(i, j int) bool {
		return lanRank(ips[i]) < lanRank(ips[j])
	})
	return ips
}

func lanRank(ip string) int {
	switch {
	case strings.HasPrefix(ip, "192.168."):
		return 0
	case strings.HasPrefix(ip, "10."):
		return 1
	default:
		return 2
	}
}
