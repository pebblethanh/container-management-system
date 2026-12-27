package gateway

import (
	"io/fs"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWebPage_ADR_0011(t *testing.T) {
	f := setup(t, nil)
	page := f.do("GET", "/", "", "X-API-Key", "")
	require.Equal(t, 200, page.StatusCode, "the page itself needs no key")
	require.Equal(t, "text/html; charset=utf-8", page.Header.Get("Content-Type"))

	css := f.do("GET", "/ui/app.css", "", "X-API-Key", "")
	linked := map[string]bool{"/ui/OFL.txt": true} // the fonts' licence travels with them
	for _, m := range regexp.MustCompile(`(?:src="|href="|url\()(/ui/[^")]+)`).FindAllStringSubmatch(string(page.body)+string(css.body), -1) {
		linked[m[1]] = true
	}
	served := map[string]bool{}
	for file, contentType := range webTypes {
		served["/ui/"+file] = true
		res := f.do("GET", "/ui/"+file, "", "X-API-Key", "")
		require.Equal(t, 200, res.StatusCode, file)
		require.Equal(t, contentType, res.Header.Get("Content-Type"), file)
		require.NotEmpty(t, res.body, file)
	}
	require.Equal(t, linked, served, "everything the page loads is served, and nothing more")

	files, err := fs.ReadDir(webFiles, "web")
	require.NoError(t, err)
	require.Len(t, files, len(served)+1, "no forgotten file in the binary")
	require.Equal(t, 404, f.do("GET", "/ui/", "", "X-API-Key", "").StatusCode, "no directory listing")
}

func TestWebPageIsLockedDown_NFR_09(t *testing.T) {
	f := setup(t, nil)
	page := f.do("GET", "/", "", "X-API-Key", "")
	policy := page.Header.Get("Content-Security-Policy")
	require.Contains(t, policy, "default-src 'none'")
	require.Contains(t, policy, "frame-ancestors 'none'")
	require.NotContains(t, policy, "unsafe")
	require.Equal(t, "nosniff", page.Header.Get("X-Content-Type-Options"))

	html := string(page.body)
	require.NotRegexp(t, `(?i)<script>|<style|\sstyle=|\son[a-z]+=`, html, "the policy would block inline code")
	js, err := webFiles.ReadFile("web/app.js")
	require.NoError(t, err)
	for _, bad := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "localStorage"} {
		require.NotContains(t, string(js), bad)
	}
	for _, c := range []string{html, string(js)} {
		require.NotRegexp(t, `(?:src|href)="(?:https?:)?//`, c, "nothing is loaded from elsewhere")
	}
}
