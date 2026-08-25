package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"go02-neighbor-help/internal/model"
)

type observedContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *observedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.checked) })
	return err
}

func TestCreatePostHonorsCancellationWhileWaitingForStoreLock(t *testing.T) {
	mem := NewMemoryStore(time.Now, nil)
	base, cancel := context.WithCancel(context.Background())
	ctx := &observedContext{Context: base, checked: make(chan struct{})}

	mem.mu.Lock()
	result := make(chan error, 1)
	go func() {
		_, err := mem.CreatePost(ctx, model.HelpPost{
			Type: model.PostRequest, Status: model.PostOpen, Category: model.CategoryDelivery,
			Urgency: model.UrgencyNormal, Title: "已取消的发布", Content: "等待锁期间请求被取消",
			AuthorID: "usr-context-cancel",
		})
		result <- err
	}()

	<-ctx.checked
	cancel()
	mem.mu.Unlock()

	if err := <-result; err != context.Canceled {
		t.Fatalf("CreatePost continued after cancellation while blocked on the store lock: err=%v want=%v", err, context.Canceled)
	}
	posts, err := mem.ListPosts(context.Background(), model.PostFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(posts) != 0 {
		t.Fatalf("canceled CreatePost left durable state behind: posts=%d want=0", len(posts))
	}
}
