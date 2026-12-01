package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Addr, DatabaseURL, RedisAddr, S3Endpoint, S3AccessKey, S3SecretKey, S3Bucket, Token string
	S3Secure                                                                            bool
	Brokers, Origins                                                                    []string
}

func Load() (Config, error) {
	c := Config{Addr: env("HTTP_ADDR", "127.0.0.1:8080"), DatabaseURL: os.Getenv("DATABASE_URL"), RedisAddr: env("REDIS_ADDR", "localhost:16379"), S3Endpoint: env("S3_ENDPOINT", "localhost:9000"), S3AccessKey: os.Getenv("S3_ACCESS_KEY"), S3SecretKey: os.Getenv("S3_SECRET_KEY"), S3Bucket: env("S3_BUCKET", "videos"), Token: os.Getenv("API_TOKEN"), Brokers: split(env("KAFKA_BROKERS", "localhost:9092")), Origins: split(env("ALLOWED_ORIGINS", "http://localhost:5173"))}
	var err error
	c.S3Secure, err = strconv.ParseBool(env("S3_SECURE", "false"))
	if err != nil {
		return c, fmt.Errorf("S3_SECURE must be a boolean")
	}
	if c.DatabaseURL == "" || c.S3AccessKey == "" || c.S3SecretKey == "" || len(c.Token) < 16 {
		return c, fmt.Errorf("DATABASE_URL, S3_ACCESS_KEY, S3_SECRET_KEY and API_TOKEN (at least 16 characters) are required")
	}
	if len(c.Brokers) == 0 {
		return c, fmt.Errorf("KAFKA_BROKERS is empty")
	}
	for _, origin := range c.Origins {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			return c, fmt.Errorf("invalid ALLOWED_ORIGINS entry")
		}
	}
	return c, nil
}
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func split(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}
