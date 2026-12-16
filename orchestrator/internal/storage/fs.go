package storage

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type FileStore struct {
	dir      string
	public   string
	secret   string
}

func NewFileStore(dir, publicBase, secret string) (*FileStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FileStore{dir: dir, public: strings.TrimRight(publicBase, "/"), secret: secret}, nil
}

func (s *FileStore) Put(_ context.Context, key, _ string, body io.Reader, _ int64) error {
	path := s.pathFor(key)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, body)
	return err
}

func (s *FileStore) PresignGet(_ context.Context, key string, ttl time.Duration) (string, error) {
	exp := time.Now().Add(ttl).Unix()
	sig := s.sign(key, exp)
	values := url.Values{}
	values.Set("key", key)
	values.Set("exp", strconv.FormatInt(exp, 10))
	values.Set("sig", sig)
	return s.public + "/v1/objects?" + values.Encode(), nil
}

func (s *FileStore) Verify(key, exp, sig string) error {
	n, err := strconv.ParseInt(exp, 10, 64)
	if err != nil {
		return fmt.Errorf("bad expiry")
	}
	if time.Now().Unix() > n {
		return fmt.Errorf("expired")
	}
	if !hmac.Equal([]byte(sig), []byte(s.sign(key, n))) {
		return fmt.Errorf("bad signature")
	}
	return nil
}

func (s *FileStore) Open(key string) (*os.File, error) {
	return os.Open(s.pathFor(key))
}

func (s *FileStore) sign(key string, exp int64) string {
	mac := hmac.New(sha256.New, []byte(s.secret))
	_, _ = fmt.Fprintf(mac, "%s:%d", key, exp)
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *FileStore) pathFor(key string) string {
	clean := filepath.Clean("/" + key)
	return filepath.Join(s.dir, strings.TrimPrefix(clean, string(filepath.Separator)))
}
