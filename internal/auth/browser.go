package auth

import (
	"context"
	"fmt"
	"os/exec"
	"runtime"
)

// OpenBrowser はデフォルトのブラウザで URL を開きます。
//
// 依存を増やさないよう、OS ごとの標準的なコマンドを直接呼びます。
func OpenBrowser(url string) error {
	// ブラウザは hbg より長く生きるので、実行に期限は設けない。
	ctx := context.Background()

	name, args := browserCommand(runtime.GOOS, url)
	cmd := exec.CommandContext(ctx, name, args...)

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("ブラウザを開けませんでした: %w", err)
	}
	// 終了は待たない。ブラウザが開いたままプロセスが残るため。
	go func() { _ = cmd.Wait() }()
	return nil
}

// browserCommand は、goos で url を開くためのコマンドと引数を返します。
//
// Windows では cmd を通しません。以前は `cmd /c start "" <url>` で開いて
// いましたが、URL に空白がないと Go は引用符を付けずに渡すため、cmd が
// `&` をコマンドの区切りとして解釈し、URL が最初の `&` で切れていました。
// 認可 URL はパラメータが `&` で並ぶので、ブラウザには先頭の1つしか届かず、
// Google は「Required parameter is missing: response_type」で止まっていました。
// rundll32 は残りのコマンドラインをそのまま URL として受け取るので、
// `&` を含んでも切れません。
func browserCommand(goos, url string) (string, []string) {
	switch goos {
	case "windows":
		return "rundll32", []string{"url.dll,FileProtocolHandler", url}
	case "darwin":
		return "open", []string{url}
	default:
		return "xdg-open", []string{url}
	}
}
