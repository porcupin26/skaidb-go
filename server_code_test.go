package skaidb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServerCode(t *testing.T) {
	dir := os.Getenv("SKAIDB_CONFORMANCE")
	if dir == "" {
		dir = "conformance"
	}
	data, err := os.ReadFile(filepath.Join(dir, "errors.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		want, message, ok := strings.Cut(strings.TrimSuffix(line, "\r"), "\t")
		if !ok {
			t.Fatal(line)
		}
		if want == "-" {
			want = ""
		}
		if got := ServerCode(serverError(message)); got != want {
			t.Errorf("%s: got %q, want %q", message, got, want)
		}
	}
}
