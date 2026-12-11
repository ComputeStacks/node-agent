package gateway

import (
	"net/url"
	"strings"
)

// The controller's DATABASE_URL is written for Rails and may carry `pool=N`,
// which pgx would send to the server as a run-time parameter and the server
// rejects. These rewrite it for pgx.

// poolURL maps Rails' pool=N to pgxpool's pool_max_conns (unless that is set).
func poolURL(databaseURL string) string {
	return rewriteQuery(databaseURL, func(q url.Values) {
		if p := q.Get("pool"); p != "" && q.Get("pool_max_conns") == "" {
			q.Set("pool_max_conns", p)
		}
		q.Del("pool")
	})
}

// connURL drops pool settings for a single pgx connection.
func connURL(databaseURL string) string {
	return rewriteQuery(databaseURL, func(q url.Values) {
		for k := range q {
			if k == "pool" || strings.HasPrefix(k, "pool_") {
				q.Del(k)
			}
		}
	})
}

func rewriteQuery(databaseURL string, f func(url.Values)) string {
	if !strings.HasPrefix(databaseURL, "postgres://") && !strings.HasPrefix(databaseURL, "postgresql://") {
		return databaseURL
	}
	u, err := url.Parse(databaseURL)
	if err != nil || u.RawQuery == "" {
		return databaseURL
	}
	q := u.Query()
	f(q)
	u.RawQuery = q.Encode()
	return u.String()
}
