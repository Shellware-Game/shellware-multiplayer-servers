package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type playerTicketClaims struct {
	UserID   int    `json:"uid"`
	Username string `json:"username"`
	Code     string `json:"code"`
	Expires  int64  `json:"exp"`
	ID       string `json:"jti"`
}

var (
	authCodePattern = regexp.MustCompile(`^SW-[A-F0-9]{6}$`)
	ticketIDPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
	colorPattern    = regexp.MustCompile(`^#[0-9a-fA-F]{6}$`)
)

func verifyPlayerTicket(ticket string, secret []byte, now time.Time) (playerTicketClaims, error) {
	var claims playerTicketClaims
	if len(secret) < 32 {
		return claims, fmt.Errorf("multiplayer authentication is not configured")
	}
	parts := strings.Split(ticket, ".")
	if len(parts) != 2 || parts[0] == "" {
		return claims, fmt.Errorf("invalid ticket")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, fmt.Errorf("invalid ticket signature")
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(parts[0]))
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return claims, fmt.Errorf("invalid ticket signature")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || json.Unmarshal(payload, &claims) != nil {
		return claims, fmt.Errorf("invalid ticket claims")
	}
	currentTime := now.Unix()
	if claims.UserID <= 0 || strings.TrimSpace(claims.Username) == "" || len(claims.Username) > 32 {
		return claims, fmt.Errorf("invalid player identity")
	}
	if !authCodePattern.MatchString(claims.Code) || !ticketIDPattern.MatchString(claims.ID) {
		return claims, fmt.Errorf("invalid player ticket identifiers")
	}
	if claims.Expires <= currentTime || claims.Expires > currentTime+5*60 {
		return claims, fmt.Errorf("player ticket expired or exceeds lifetime limit")
	}
	return claims, nil
}
