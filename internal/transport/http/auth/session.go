package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"sync"
	"time"
)

// ---------- in-memory sessions, keyed by SHA-256 of the token ----------

type Session struct {
	Created, LastSeen time.Time
	CSRF              string
}

type Store struct {
	mu        sync.Mutex
	sessions  map[[32]byte]*Session
	idle, max time.Duration
	now       func() time.Time
}

func NewStore(idle, max time.Duration) *Store {
	return &Store{sessions: map[[32]byte]*Session{}, idle: idle, max: max, now: time.Now}
}

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func (s *Store) Create() (token string, sess Session, err error) {
	if token, err = randomToken(); err != nil {
		return "", Session{}, err
	}
	csrf, err := randomToken()
	if err != nil {
		return "", Session{}, err
	}
	now := s.now()
	sess = Session{Created: now, LastSeen: now, CSRF: csrf}
	s.mu.Lock()
	cp := sess
	s.sessions[sha256.Sum256([]byte(token))] = &cp
	s.mu.Unlock()
	return token, sess, nil
}

func (s *Store) Get(token string) (Session, bool) {
	key := sha256.Sum256([]byte(token))
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[key]
	if !ok {
		return Session{}, false
	}
	now := s.now()
	if now.Sub(sess.LastSeen) > s.idle || now.Sub(sess.Created) > s.max {
		delete(s.sessions, key)
		return Session{}, false
	}
	sess.LastSeen = now
	return *sess, true
}

func (s *Store) Delete(token string) {
	s.mu.Lock()
	delete(s.sessions, sha256.Sum256([]byte(token)))
	s.mu.Unlock()
}

func (s *Store) Reap() { // call every minute from a goroutine
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range s.sessions {
		if now.Sub(v.LastSeen) > s.idle || now.Sub(v.Created) > s.max {
			delete(s.sessions, k)
		}
	}
}
