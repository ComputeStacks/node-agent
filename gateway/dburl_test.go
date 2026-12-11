package gateway

import "testing"

func TestDatabaseURLRewrite(t *testing.T) {
	in := "postgresql://u:p%40ss@db:5432/cs?pool=10&sslmode=disable"
	if got, want := poolURL(in), "postgresql://u:p%40ss@db:5432/cs?pool_max_conns=10&sslmode=disable"; got != want {
		t.Fatalf("poolURL = %q, want %q", got, want)
	}
	if got, want := connURL(in), "postgresql://u:p%40ss@db:5432/cs?sslmode=disable"; got != want {
		t.Fatalf("connURL = %q, want %q", got, want)
	}
	if got := connURL("postgresql://db/cs?pool_max_conns=4"); got != "postgresql://db/cs" {
		t.Fatalf("connURL pool_ = %q", got)
	}
	for _, s := range []string{"host=db dbname=cs", "postgresql://db/cs"} {
		if poolURL(s) != s || connURL(s) != s {
			t.Fatalf("unchanged input %q was rewritten", s)
		}
	}
}
