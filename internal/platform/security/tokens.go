package security

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

var (
	// ErrInvalidToken is returned for any token that fails validation.
	ErrInvalidToken = errors.New("invalid token")
)

// TokenManager issues and verifies HS256 access tokens with a pinned algorithm,
// issuer, audience and lifetime.
type TokenManager struct {
	secret    []byte
	issuer    string
	audience  string
	accessTTL time.Duration
	now       func() time.Time
}

// AccessClaims are the verified claims carried by an access token.
type AccessClaims struct {
	UserID    uuid.UUID
	OrgID     uuid.UUID
	Role      string
	Email     string
	TokenID   string
	ExpiresAt time.Time
	IssuedAt  time.Time
}

type jwtClaims struct {
	jwt.RegisteredClaims
	OrgID     string `json:"org"`
	Role      string `json:"role"`
	Email     string `json:"email"`
	TokenType string `json:"typ"`
}

// NewTokenManager validates and stores signing configuration.
func NewTokenManager(secret, issuer, audience string, accessTTL time.Duration) (*TokenManager, error) {
	if len(secret) < 32 {
		return nil, errors.New("jwt secret must be at least 32 bytes")
	}
	if issuer == "" || audience == "" {
		return nil, errors.New("jwt issuer and audience are required")
	}
	if accessTTL <= 0 {
		return nil, errors.New("access token ttl must be positive")
	}
	return &TokenManager{secret: []byte(secret), issuer: issuer, audience: audience, accessTTL: accessTTL, now: time.Now}, nil
}

// WithClock overrides the time source (tests).
func (m *TokenManager) WithClock(now func() time.Time) *TokenManager {
	m.now = now
	return m
}

// IssueAccessToken signs a new access token for a user in an organization.
func (m *TokenManager) IssueAccessToken(userID, orgID uuid.UUID, role, email string) (string, time.Time, error) {
	now := m.now().UTC()
	expires := now.Add(m.accessTTL)
	claims := jwtClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID.String(),
			Issuer:    m.issuer,
			Audience:  jwt.ClaimStrings{m.audience},
			ExpiresAt: jwt.NewNumericDate(expires),
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now.Add(-5 * time.Second)),
			ID:        uuid.NewString(),
		},
		OrgID:     orgID.String(),
		Role:      role,
		Email:     email,
		TokenType: "access",
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(m.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign access token: %w", err)
	}
	return signed, expires, nil
}

// ParseAccessToken verifies signature, algorithm, issuer, audience and
// expiry, and returns the typed claims.
func (m *TokenManager) ParseAccessToken(raw string) (*AccessClaims, error) {
	claims := &jwtClaims{}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(m.issuer),
		jwt.WithAudience(m.audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(15*time.Second),
		jwt.WithTimeFunc(m.now),
	)
	tok, err := parser.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if t.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, fmt.Errorf("unexpected signing method %q", t.Method.Alg())
		}
		return m.secret, nil
	})
	if err != nil || !tok.Valid {
		return nil, ErrInvalidToken
	}
	if claims.TokenType != "access" {
		return nil, ErrInvalidToken
	}
	userID, err := uuid.Parse(claims.Subject)
	if err != nil {
		return nil, ErrInvalidToken
	}
	orgID, err := uuid.Parse(claims.OrgID)
	if err != nil {
		return nil, ErrInvalidToken
	}
	if claims.ExpiresAt == nil || claims.IssuedAt == nil {
		return nil, ErrInvalidToken
	}
	return &AccessClaims{
		UserID:    userID,
		OrgID:     orgID,
		Role:      claims.Role,
		Email:     claims.Email,
		TokenID:   claims.ID,
		ExpiresAt: claims.ExpiresAt.Time,
		IssuedAt:  claims.IssuedAt.Time,
	}, nil
}

// GenerateOpaqueToken creates a 256-bit random token and its SHA-256 hash.
// Only the hash is persisted; the raw value is returned to the client once.
func GenerateOpaqueToken() (raw string, hash []byte, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", nil, fmt.Errorf("generate random token: %w", err)
	}
	raw = base64.RawURLEncoding.EncodeToString(buf)
	return raw, HashOpaqueToken(raw), nil
}

// HashOpaqueToken hashes a raw refresh token for storage and lookup.
func HashOpaqueToken(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}
