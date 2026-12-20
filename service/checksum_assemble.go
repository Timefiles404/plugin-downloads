package service

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"
)

func concatSegments(destBase, outPart string, segments []partSegmentSpec) error {
	outF, err := os.OpenFile(outPart, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	buf := make([]byte, 256*1024)
	for _, seg := range segments {
		segPath := fmt.Sprintf("%s.part%d", destBase, seg.Index)
		want := seg.End - seg.Start + 1
		inF, oErr := os.Open(segPath)
		if oErr != nil {
			_ = outF.Close()
			return oErr
		}
		copied, cErr := io.CopyBuffer(outF, io.LimitReader(inF, want), buf)
		_ = inF.Close()
		if cErr != nil {
			_ = outF.Close()
			return cErr
		}
		if copied != want {
			_ = outF.Close()
			return fmt.Errorf("segment %d byte count mismatch during assembly: copied %d, expected %d", seg.Index, copied, want)
		}
	}
	if err := outF.Close(); err != nil {
		return err
	}
	for _, seg := range segments {
		_ = os.Remove(fmt.Sprintf("%s.part%d", destBase, seg.Index))
	}
	return nil
}

func computeFileSHA256(filePath string) (string, int64, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// verifyFileSHA256 verifies a downloaded file's cryptographic digest against `expectedHex`:
//   - 64 hex characters (or `sha256:<64-hex>`) -> SHA-256
//   - 128 hex characters (or `sha512:<128-hex>`) -> SHA-512 (e.g. Google Antigravity's signed auto-updater manifests)
func verifyFileSHA256(filePath, expectedHex string) error {
	clean := strings.ToLower(strings.TrimSpace(expectedHex))
	var h hash.Hash
	var algo string
	switch {
	case strings.HasPrefix(clean, "sha512:"):
		clean = strings.TrimPrefix(clean, "sha512:")
		if len(clean) != sha512.Size*2 {
			return fmt.Errorf("invalid SHA-512 digest length (%d hex chars)", len(clean))
		}
		h, algo = sha512.New(), "SHA-512"
	case strings.HasPrefix(clean, "sha256:"):
		clean = strings.TrimPrefix(clean, "sha256:")
		if len(clean) != sha256.Size*2 {
			return fmt.Errorf("invalid SHA-256 digest length (%d hex chars)", len(clean))
		}
		h, algo = sha256.New(), "SHA-256"
	case len(clean) == sha512.Size*2:
		h, algo = sha512.New(), "SHA-512"
	case len(clean) == sha256.Size*2:
		h, algo = sha256.New(), "SHA-256"
	default:
		return fmt.Errorf("unsupported checksum format (%d chars): expected 64-char SHA-256 or 128-char SHA-512", len(clean))
	}
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, clean) {
		return fmt.Errorf("%s mismatch: expected %s, got %s", algo, clean, got)
	}
	return nil
}
