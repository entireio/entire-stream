//go:build !unix

package streamcmd

import "errors"

// otherCodex can't list other processes' folders here.
func otherCodex(string) ([]int, error) {
	return nil, errors.New("not supported on this platform")
}
