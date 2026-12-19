package auth

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// 認可 URL はパラメータを `&` でつなぐので、`&` で切れずにそのまま
// ブラウザへ渡ることを確かめる。Windows で cmd を通していたころは、
// 最初の `&` で切れて response_type が抜けていた。
func TestBrowserCommandKeepsWholeURL(t *testing.T) {
	cfg := GoogleDriveOAuth2Config(ClientCredentials{ClientID: "test-client-id"})
	cfg.RedirectURL = RedirectURI("", 53682)
	url := cfg.AuthCodeURL("state", GoogleAuthCodeOptions()...)

	for _, goos := range []string{"windows", "darwin", "linux"} {
		t.Run(goos, func(t *testing.T) {
			name, args := browserCommand(goos, url)
			if name == "cmd" {
				t.Fatalf("cmd を通すと `&` で URL が切れます: %s %q", name, args)
			}
			if len(args) == 0 || args[len(args)-1] != url {
				t.Errorf("最後の引数が URL そのものではありません: %q", args)
			}
		})
	}
}

// 実際にブラウザを開いて、`&` を含む URL のクエリが全部届くかを確かめる。
// デフォルトのブラウザにタブが開くので、HBG_BROWSER_TEST=1 のときだけ動かす。
func TestOpenBrowserDeliversWholeQuery(t *testing.T) {
	if os.Getenv("HBG_BROWSER_TEST") != "1" {
		t.Skip("HBG_BROWSER_TEST=1 のときだけ動かします（ブラウザが開きます）")
	}

	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case got <- r.URL.RawQuery:
		default:
		}
		writeHTML(w, http.StatusOK, "hbg のテスト", "このタブは閉じて構いません。")
	}))
	defer srv.Close()

	const query = "access_type=offline&client_id=x&response_type=code&state=s"
	if err := OpenBrowser(srv.URL + "/callback?" + query); err != nil {
		t.Fatalf("OpenBrowser: %v", err)
	}

	select {
	case q := <-got:
		if q != query {
			t.Errorf("届いたクエリ = %q, want %q", q, query)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("ブラウザからの要求が届きませんでした")
	}
}
