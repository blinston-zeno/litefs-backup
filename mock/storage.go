package mock

import (
	"context"
	"io"
	"os"

	"github.com/stephen/litefs-backup/store"
)

var _ store.StorageClient = (*StorageClient)(nil)

type StorageClient struct {
	CloseFunc        func() error
	OrgIDsFunc       func(ctx context.Context) ([]int, error)
	ClustersFunc     func(ctx context.Context) ([]string, error)
	DatabasesFunc    func(ctx context.Context, cluster string) ([]string, error)
	LevelsFunc       func(ctx context.Context, cluster, database string) ([]int, error)
	MetadataFunc     func(ctx context.Context, path store.StoragePath) (store.StorageMetadata, error)
	OpenFileFunc     func(ctx context.Context, path store.StoragePath) (io.ReadCloser, error)
	WriteFileFunc    func(ctx context.Context, path store.StoragePath, r io.Reader) error
	DeleteFilesFunc  func(ctx context.Context, paths []store.StoragePath) error
	IteratorFunc     func(ctx context.Context, cluster, database string, level int) (store.StoragePathIterator, error)
	PutIfAbsentFunc  func(ctx context.Context, key string, data []byte) error
	GetObjectFunc    func(ctx context.Context, key string) ([]byte, error)
	PutObjectFunc    func(ctx context.Context, key string, data []byte) error
	DeleteObjectFunc func(ctx context.Context, key string) error
}

func (c *StorageClient) Close() error {
	return c.CloseFunc()
}

func (c *StorageClient) OrgIDs(ctx context.Context) ([]int, error) {
	return c.OrgIDsFunc(ctx)
}

func (c *StorageClient) Clusters(ctx context.Context) ([]string, error) {
	return c.ClustersFunc(ctx)
}

func (c *StorageClient) Databases(ctx context.Context, cluster string) ([]string, error) {
	return c.DatabasesFunc(ctx, cluster)
}

func (c *StorageClient) Levels(ctx context.Context, cluster, database string) ([]int, error) {
	return c.LevelsFunc(ctx, cluster, database)
}

func (c *StorageClient) Metadata(ctx context.Context, path store.StoragePath) (store.StorageMetadata, error) {
	return c.MetadataFunc(ctx, path)
}

func (c *StorageClient) OpenFile(ctx context.Context, path store.StoragePath) (io.ReadCloser, error) {
	return c.OpenFileFunc(ctx, path)
}

func (c *StorageClient) WriteFile(ctx context.Context, path store.StoragePath, r io.Reader) error {
	return c.WriteFileFunc(ctx, path, r)
}

func (c *StorageClient) DeleteFiles(ctx context.Context, paths []store.StoragePath) error {
	return c.DeleteFilesFunc(ctx, paths)
}

func (c *StorageClient) Iterator(ctx context.Context, cluster, database string, level int) (store.StoragePathIterator, error) {
	return c.IteratorFunc(ctx, cluster, database, level)
}

// PutIfAbsent, GetObject, PutObject, and DeleteObject default to a trivial
// "always succeeds, nothing stored" implementation when their Func field is
// left unset -- most callers of this mock only care about the LTX
// StoragePath-based methods above and don't set up lease-specific
// expectations; defaulting to success keeps them from having to.

func (c *StorageClient) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if c.PutIfAbsentFunc == nil {
		return nil
	}
	return c.PutIfAbsentFunc(ctx, key, data)
}

func (c *StorageClient) GetObject(ctx context.Context, key string) ([]byte, error) {
	if c.GetObjectFunc == nil {
		return nil, os.ErrNotExist
	}
	return c.GetObjectFunc(ctx, key)
}

func (c *StorageClient) PutObject(ctx context.Context, key string, data []byte) error {
	if c.PutObjectFunc == nil {
		return nil
	}
	return c.PutObjectFunc(ctx, key, data)
}

func (c *StorageClient) DeleteObject(ctx context.Context, key string) error {
	if c.DeleteObjectFunc == nil {
		return nil
	}
	return c.DeleteObjectFunc(ctx, key)
}
