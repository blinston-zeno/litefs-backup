package cmd

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
	"github.com/superfly/ltx"
)

// sqliteHeaderMagic is the fixed 16-byte magic string at the start of every
// well-formed SQLite database file.
const sqliteHeaderMagic = "SQLite format 3\x00"

// exportCmd represents the export command
var exportCmd = &cobra.Command{
	Use:     "export",
	Short:   "Export and download the database at its current position",
	Aliases: []string{"e"},
	Args:    cobra.ExactArgs(1),
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if format, _ := cmd.Flags().GetString("format"); format != "ltx" && format != "sqlite" {
			return fmt.Errorf("invalid format: %s", format)
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		format, _ := cmd.Flags().GetString("format")

		r, err := Client().ExportDatabase(cmd.Context(), args[0], format)
		if err != nil {
			return err
		}
		defer func() { _ = r.Close() }()

		output, _ := cmd.Flags().GetString("output")

		// Stage the download in a temp file (in the same directory as the
		// final destination so the eventual rename is atomic, or in the
		// default temp dir when writing to stdout) instead of streaming
		// straight to the destination/stdout. This is a backup tool: a
		// server-side failure that arrives mid-stream (after headers/status
		// are already committed) must never surface as a silently
		// truncated/corrupt export with exit 0 (B3). We only ever touch the
		// real destination after the downloaded bytes have been verified.
		tmpDir := os.TempDir()
		if output != "" {
			tmpDir = filepath.Dir(output)
		}
		tmp, err := os.CreateTemp(tmpDir, ".lfsb-export-*.tmp")
		if err != nil {
			return err
		}
		tmpPath := tmp.Name()
		removeTmp := true
		defer func() {
			if removeTmp {
				_ = os.Remove(tmpPath)
			}
		}()

		if _, err := io.Copy(tmp, r); err != nil {
			_ = tmp.Close()
			return err
		}
		if err := tmp.Close(); err != nil {
			return err
		}

		if err := verifyExport(tmpPath, format); err != nil {
			return fmt.Errorf("exported data failed integrity check: %w", err)
		}

		if output == "" {
			f, err := os.Open(tmpPath)
			if err != nil {
				return err
			}
			defer func() { _ = f.Close() }()

			if _, err := io.Copy(os.Stdout, f); err != nil {
				return err
			}
			return nil
		}

		if err := os.Rename(tmpPath, output); err != nil {
			return err
		}
		removeTmp = false
		return nil
	},
}

// verifyExport confirms that the data staged at path is a well-formed,
// complete export in the given format before it is handed to the caller.
func verifyExport(path, format string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	if format == "ltx" {
		if err := ltx.NewDecoder(f).Verify(); err != nil {
			return fmt.Errorf("invalid ltx stream: %w", err)
		}
		return nil
	}
	return verifySQLiteFile(f)
}

// verifySQLiteFile checks that f starts with the SQLite header magic and
// that its total length matches the file size the header itself declares
// (page size x page count). A mid-stream failure that appends or truncates
// bytes after a partial/complete write will fail this check even though no
// I/O error ever occurred.
func verifySQLiteFile(f *os.File) error {
	var hdr [32]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return fmt.Errorf("truncated sqlite header: %w", err)
	}
	if string(hdr[:16]) != sqliteHeaderMagic {
		return fmt.Errorf("missing sqlite header magic")
	}

	pageSize := int64(binary.BigEndian.Uint16(hdr[16:18]))
	if pageSize == 1 {
		pageSize = 65536 // special-cased encoding for a 65536-byte page size
	}
	if pageSize <= 0 {
		return fmt.Errorf("invalid page size in sqlite header")
	}

	pageCount := int64(binary.BigEndian.Uint32(hdr[28:32]))
	if pageCount == 0 {
		// Legacy sqlite files may leave this field unset; fall back to a
		// weaker (but still useful) check that the body is page-aligned.
		info, err := f.Stat()
		if err != nil {
			return err
		}
		if info.Size()%pageSize != 0 {
			return fmt.Errorf("size %d is not a multiple of page size %d", info.Size(), pageSize)
		}
		return nil
	}

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if want := pageSize * pageCount; info.Size() != want {
		return fmt.Errorf("size mismatch: got %d bytes, header declares %d bytes (%d pages x %d)", info.Size(), want, pageCount, pageSize)
	}
	return nil
}

func init() {
	rootCmd.AddCommand(exportCmd)

	exportCmd.Flags().StringP("output", "o", "", "output file")
	exportCmd.Flags().StringP("format", "f", "sqlite", "format: sqlite (default) or ltx")
}
