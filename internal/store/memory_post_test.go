package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"go02-neighbor-help/internal/model"
)

// TestCreatePostRespectsContextCancelledWhileAwaitingLock 复现“发布求助请求在等待
// 存储锁期间被取消”的竞态：另一个写者持锁期间，本请求的 context 已取消。修复前，
// CreatePost 的前置 ctx.Err() 检查早已通过，拿到锁后仍会写入帖子并触发持久化，
// 导致客户端以为失败却留下真实帖子。修复后，拿到锁后必须再次确认 context 仍有效。
func TestCreatePostRespectsContextCancelledWhileAwaitingLock(t *testing.T) {
	mem := NewMemoryStore(time.Now, nil)
	ctx := context.Background()

	author, err := mem.CreateUser(ctx, model.User{Username: "cl", DisplayName: "cl", Role: model.RoleResident})
	if err != nil {
		t.Fatal(err)
	}

	persisted := make(chan struct{}, 1)
	mem.SetPersistHook(func() { persisted <- struct{}{} })

	// 另一个写者先持锁，制造 CreatePost 在 s.mu.Lock() 上等待的窗口。
	holder := make(chan struct{})
	release := make(chan struct{})
	go func() {
		mem.mu.Lock()
		close(holder)
		<-release
		mem.mu.Unlock()
	}()
	<-holder

	reqCtx, cancel := context.WithCancel(ctx)
	post := model.HelpPost{
		Type: model.PostRequest, Category: model.CategoryOther, Urgency: model.UrgencyNormal,
		Title: "取消的求助", Content: "等待锁期间被取消", AuthorID: author.ID, Status: model.PostDraft,
	}

	type result struct {
		out model.HelpPost
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := mem.CreatePost(reqCtx, post)
		done <- result{out, err}
	}()

	// 给 goroutine 足够时间通过前置 ctx.Err() 检查并在 s.mu.Lock() 上阻塞：
	// 持锁者未放行前它只能卡在这里。确认其已卡在锁上后再取消请求，再放行持锁者，
	// 使 CreatePost 拿到锁——此时 context 已取消，必须放弃写入。
	time.Sleep(50 * time.Millisecond)
	cancel()
	close(release)

	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", r.err)
		}
		if r.out.ID != "" {
			t.Fatalf("cancelled create should not return a persisted post, got id=%s", r.out.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CreatePost did not return after context cancel")
	}

	// 帖子不应被写入内存，也不应触发持久化。
	posts, err := mem.ListPosts(ctx, model.PostFilter{AuthorID: author.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(posts) != 0 {
		t.Fatalf("cancelled create must not persist a post, got %d posts", len(posts))
	}
	select {
	case <-persisted:
		t.Fatal("cancelled create triggered persistence")
	case <-time.After(100 * time.Millisecond):
	}
}

// TestUpdatePostRespectsContextCancelledWhileAwaitingLock 验证发布路径同样尊重
// 在等待锁期间被取消的请求：UpdatePost 拿到锁后若 context 已取消，必须直接放弃，
// 不得推进帖子状态或触发持久化。
func TestUpdatePostRespectsContextCancelledWhileAwaitingLock(t *testing.T) {
	mem := NewMemoryStore(time.Now, nil)
	ctx := context.Background()

	author, err := mem.CreateUser(ctx, model.User{Username: "ul", DisplayName: "ul", Role: model.RoleResident})
	if err != nil {
		t.Fatal(err)
	}
	created, err := mem.CreatePost(ctx, model.HelpPost{
		Type: model.PostRequest, Category: model.CategoryOther, Urgency: model.UrgencyNormal,
		Title: "待发布", Content: "等待锁期间被取消", AuthorID: author.ID, Status: model.PostDraft,
	})
	if err != nil {
		t.Fatal(err)
	}

	persisted := make(chan struct{}, 4)
	mem.SetPersistHook(func() { persisted <- struct{}{} })

	holder := make(chan struct{})
	release := make(chan struct{})
	go func() {
		mem.mu.Lock()
		close(holder)
		<-release
		mem.mu.Unlock()
	}()
	<-holder

	reqCtx, cancel := context.WithCancel(ctx)
	toPublish := created
	toPublish.Status = model.PostOpen

	type result struct {
		out model.HelpPost
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := mem.UpdatePost(reqCtx, toPublish)
		done <- result{out, err}
	}()

	// 给 goroutine 足够时间通过前置 ctx.Err() 检查并在 s.mu.Lock() 上阻塞，
	// 再取消请求、放行持锁者，使 UpdatePost 拿到锁时 context 已取消。
	time.Sleep(50 * time.Millisecond)
	cancel()
	close(release)

	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", r.err)
		}
		if r.out.Status == model.PostOpen {
			t.Fatalf("cancelled update should not publish the post, got status=%s", r.out.Status)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("UpdatePost did not return after context cancel")
	}

	stored, err := mem.GetPost(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != model.PostDraft {
		t.Fatalf("cancelled update must not advance post status, got %s", stored.Status)
	}
}
