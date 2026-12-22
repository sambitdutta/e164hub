package objectstorage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	gs "cloud.google.com/go/storage"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/api/iterator"
	"k8s.io/klog/v2"
)

const FolderSeparator = "/"

type ObjectStorage struct {
	client *gs.Client
	bucket *gs.BucketHandle
	path   string
}

func New(client *gs.Client, bucketName string, folders ...string) *ObjectStorage {
	return &ObjectStorage{
		client: client,
		bucket: client.Bucket(bucketName),
		path:   concatObjectStoragePath("", folders...),
	}
}

func (s *ObjectStorage) BucketName() string {
	return s.bucket.BucketName()
}

// Client returns the underlying GCS client
func (s *ObjectStorage) Client() *gs.Client {
	return s.client
}

func (s *ObjectStorage) Folder(parts ...string) *ObjectStorage {
	clone := *s
	clone.path = concatObjectStoragePath(s.path, parts...)
	return &clone
}

func (s *ObjectStorage) Root() *ObjectStorage {
	clone := *s
	clone.path = ""
	return &clone
}

func (s *ObjectStorage) Location() string {
	var builder strings.Builder
	builder.WriteString("gs://")
	builder.WriteString(s.bucket.BucketName())
	builder.WriteString(FolderSeparator)
	if s.path != "" {
		builder.WriteString(s.path)
		builder.WriteString(FolderSeparator)
	}
	return builder.String()
}

// Object returns an handle relative to the storage prefix. Any leading or
// trailing slashes will be removed from name.
func (s *ObjectStorage) Object(name string) *gs.ObjectHandle {
	return s.bucket.Object(concatObjectStoragePath(s.path, name))
}

// MustResolveObjectLocation convenience method for ResolveObjectLocation that panics in case
// of an error
func (s *ObjectStorage) MustResolveObjectLocation(location string) *gs.ObjectHandle {
	h, err := s.ResolveObjectLocation(location)
	if err != nil {
		panic(err)
	}
	return h
}

// ResolveObjectLocation returns an object handle whose key is extracted from
// location. Location is in the format of gs://bucket_name/path/to/the/object.
// It will return an error if the location is not properly formatted, or the
// location bucket does not match with the one of this ObjectStorage.
func (s *ObjectStorage) ResolveObjectLocation(location string) (*gs.ObjectHandle, error) {
	u, err := url.Parse(location)

	if err != nil {
		return nil, fmt.Errorf("location '%s' is invalid: %v", location, err)
	}

	if u.Scheme != "gs" {
		return nil, fmt.Errorf("location '%s' has an invalid scheme: "+
			"expected=%s got=%s", location, "gs", u.Scheme)
	}

	if u.Host != s.bucket.BucketName() {
		return nil, fmt.Errorf("location '%s' has an invalid bucket: "+
			"expected=%s got=%s", location, s.bucket.BucketName(), u.Host)
	}

	name := u.Path
	if strings.HasPrefix(name, FolderSeparator) {
		name = name[1:]
	}

	if len(name) == 0 {
		return nil, fmt.Errorf("location '%s' has no object name", location)
	}

	return s.bucket.Object(name), nil
}

// List content of this folder
func (s *ObjectStorage) List(ctx context.Context) *gs.ObjectIterator {
	// return s.bucket.Objects(ctx, &gs.Query{Prefix: s.path + FolderSeparator})
	return s.bucket.Objects(ctx, &gs.Query{Prefix: s.path})
}

// Delete this folder and all objects contained in it
func (s *ObjectStorage) Delete(ctx context.Context) error {
	it := s.List(ctx)
	for {
		attr, err := it.Next()
		if err != nil {
			if errors.Is(err, iterator.Done) {
				break
			}
			return fmt.Errorf("cannot list %s: %w", s.Location(), err)
		}
		obj := s.bucket.Object(attr.Name).Retryer(
			gs.WithBackoff(gax.Backoff{ /* defaults are fine */ }),
			gs.WithPolicy(gs.RetryAlways),
			gs.WithErrorFunc(func(err error) bool {
				shouldRetry := gs.ShouldRetry(err)
				if shouldRetry {
					klog.Warningf("error deleting object %s: %v. Retrying ...", attr.Name, err)
				}
				return shouldRetry
			}),
		)
		if err := obj.Delete(context.Background()); err != nil && !errors.Is(err, gs.ErrObjectNotExist) {
			return fmt.Errorf("error deleting %s: %w", attr.Name, err)
		}
	}
	return nil
}

func (s *ObjectStorage) Close() error {
	return s.client.Close()
}

func concatObjectStoragePath(path string, parts ...string) string {
	var builder strings.Builder
	if len(path) > 0 {
		builder.WriteString(strings.TrimSuffix(path, FolderSeparator))
		builder.WriteString(FolderSeparator)
	}
	for i, p := range parts {
		if i == 0 {
			p = strings.TrimPrefix(p, FolderSeparator)
		} else if !strings.HasPrefix(p, FolderSeparator) {
			builder.WriteString(FolderSeparator)
		}
		builder.WriteString(strings.TrimSuffix(p, FolderSeparator))
	}
	return builder.String()
}
