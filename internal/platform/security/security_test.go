package security

import (
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

func TestPasswordHashAndVerify(t *testing.T) {
	params := Argon2Params{Memory: 8 * 1024, Time: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	hash, err := HashPasswordWithParams("correct horse battery staple", params)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if !strings.HasPrefix(hash, "$argon2id$v=19$") {
		t.Fatalf("unexpected PHC format: %s", hash)
	}
	if strings.Contains(hash, "correct horse") {
		t.Fatal("hash leaks plaintext")
	}
	ok, err := VerifyPassword("correct horse battery staple", hash)
	if err != nil || !ok {
		t.Fatalf("verify correct password: ok=%v err=%v", ok, err)
	}
	ok, err = VerifyPassword("wrong password", hash)
	if err != nil || ok {
		t.Fatalf("verify wrong password: ok=%v err=%v", ok, err)
	}
	// Salting: same password hashes differently.
	hash2, _ := HashPasswordWithParams("correct horse battery staple", params)
	if hash == hash2 {
		t.Error("two hashes of the same password should differ (unique salts)")
	}
}

func TestPasswordHashDefaultParams(t *testing.T) {
	hash, err := HashPassword("s3cret-passphrase")
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if !strings.Contains(hash, "m=65536,t=3,p=2") {
		t.Errorf("default params not used: %s", hash)
	}
	ok, err := VerifyPassword("s3cret-passphrase", hash)
	if err != nil || !ok {
		t.Fatalf("verify: ok=%v err=%v", ok, err)
	}
}

func TestVerifyRejectsMalformedHashes(t *testing.T) {
	for _, bad := range []string{"", "plain", "$argon2i$v=19$m=1,t=1,p=1$aa$bb", "$argon2id$v=18$m=65536,t=3,p=2$aa$bb", "$argon2id$v=19$m=0,t=0,p=0$aa$bb", "$argon2id$v=19$m=65536,t=3,p=2$!!!$!!!"} {
		if _, err := VerifyPassword("x", bad); err == nil {
			t.Errorf("expected error for malformed hash %q", bad)
		}
	}
}

func TestTokenManagerIssueAndParse(t *testing.T) {
	secret := "0123456789abcdef0123456789abcdef"
	tm, err := NewTokenManager(secret, "spindle", "spindle-api", 15*time.Minute)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	now := time.Now().UTC()
	tm.WithClock(func() time.Time { return now })
	uid, oid := uuid.New(), uuid.New()
	token, exp, err := tm.IssueAccessToken(uid, oid, "developer", "dev@example.com")
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if !exp.After(now) {
		t.Error("expiry must be in the future")
	}
	claims, err := tm.ParseAccessToken(token)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if claims.UserID != uid || claims.OrgID != oid || claims.Role != "developer" || claims.Email != "dev@example.com" {
		t.Errorf("claims mismatch: %+v", claims)
	}
}

func TestTokenManagerRejectsInvalidTokens(t *testing.T) {
	secret := "0123456789abcdef0123456789abcdef"
	tm, _ := NewTokenManager(secret, "spindle", "spindle-api", 15*time.Minute)
	now := time.Now().UTC()
	tm.WithClock(func() time.Time { return now })
	uid, oid := uuid.New(), uuid.New()
	valid, _, _ := tm.IssueAccessToken(uid, oid, "owner", "o@example.com")

	// Tampered payload.
	parts := strings.Split(valid, ".")
	tampered := parts[0] + "." + parts[1] + "x." + parts[2]
	if _, err := tm.ParseAccessToken(tampered); err == nil {
		t.Error("tampered token accepted")
	}
	// Different secret.
	other, _ := NewTokenManager("ffffffffffffffffffffffffffffffff", "spindle", "spindle-api", 15*time.Minute)
	if _, err := other.ParseAccessToken(valid); err == nil {
		t.Error("token accepted with a different secret")
	}
	// Wrong audience.
	wrongAud, _ := NewTokenManager(secret, "spindle", "someone-else", 15*time.Minute)
	if _, err := wrongAud.ParseAccessToken(valid); err == nil {
		t.Error("token accepted with wrong audience")
	}
	// Wrong issuer.
	wrongIss, _ := NewTokenManager(secret, "other-issuer", "spindle-api", 15*time.Minute)
	if _, err := wrongIss.ParseAccessToken(valid); err == nil {
		t.Error("token accepted with wrong issuer")
	}
	// Expired.
	expiredTM, _ := NewTokenManager(secret, "spindle", "spindle-api", 15*time.Minute)
	expiredTM.WithClock(func() time.Time { return now.Add(16 * time.Minute) })
	if _, err := expiredTM.ParseAccessToken(valid); err == nil {
		t.Error("expired token accepted")
	}
	// alg=none forgery.
	none := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": uid.String(), "org": oid.String(), "role": "owner", "email": "x@y.z", "typ": "access",
		"iss": "spindle", "aud": "spindle-api", "exp": now.Add(time.Hour).Unix(), "iat": now.Unix(),
	})
	noneStr, _ := none.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if _, err := tm.ParseAccessToken(noneStr); err == nil {
		t.Error("alg=none token accepted")
	}
	// An opaque refresh token presented as an access token must fail.
	raw, _, _ := GenerateOpaqueToken()
	if _, err := tm.ParseAccessToken(raw); err == nil {
		t.Error("opaque token accepted as access token")
	}
}

func TestNewTokenManagerValidation(t *testing.T) {
	if _, err := NewTokenManager("short", "i", "a", time.Minute); err == nil {
		t.Error("short secret should be rejected")
	}
	if _, err := NewTokenManager("0123456789abcdef0123456789abcdef", "", "a", time.Minute); err == nil {
		t.Error("empty issuer should be rejected")
	}
	if _, err := NewTokenManager("0123456789abcdef0123456789abcdef", "i", "a", 0); err == nil {
		t.Error("zero ttl should be rejected")
	}
}

func TestOpaqueTokens(t *testing.T) {
	raw1, hash1, err := GenerateOpaqueToken()
	if err != nil {
		t.Fatal(err)
	}
	raw2, hash2, _ := GenerateOpaqueToken()
	if raw1 == raw2 {
		t.Error("tokens must be unique")
	}
	if len(hash1) != 32 || len(hash2) != 32 {
		t.Errorf("hash length = %d", len(hash1))
	}
	if string(hash1) == raw1 {
		t.Error("stored hash must not equal raw token")
	}
	if string(HashOpaqueToken(raw1)) != string(hash1) {
		t.Error("hash not deterministic")
	}
}
