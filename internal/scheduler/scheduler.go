package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"time"

	"qwenwork2api/internal/accounts"
	"qwenwork2api/internal/config"
	"qwenwork2api/internal/logging"
)

// Scheduler 负责后台定时续期 Token、受限并发刷新账号积分、同步 qwork 模型目录与热扫描凭证目录。
type Scheduler struct {
	cfgMgr *config.Manager
	pool   *accounts.Pool
	logger *logging.Logger

	mu            sync.Mutex
	lastBalanceAt time.Time
	lastModelAt   time.Time
	stopCh        chan struct{}
	doneCh        chan struct{}
	cancel        context.CancelFunc
	started       bool
}

// New 创建后台定时任务调度器。
func New(cfgMgr *config.Manager, pool *accounts.Pool, logger *logging.Logger) *Scheduler {
	return &Scheduler{
		cfgMgr: cfgMgr,
		pool:   pool,
		logger: logger,
	}
}

// Start 启动后台调度循环（含启动时一次异步同步模型与刷新积分）。
func (s *Scheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.started = true
	s.stopCh = make(chan struct{})
	s.doneCh = make(chan struct{})
	s.cancel = cancel
	s.mu.Unlock()

	go s.run(runCtx)
}

// Stop 优雅停止后台调度器（立即取消飞行中的后台巡检请求，确保 systemctl stop 不被阻塞）。
func (s *Scheduler) Stop() {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	s.started = false
	close(s.stopCh)
	cancel := s.cancel
	s.cancel = nil
	done := s.doneCh
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	<-done
}

func (s *Scheduler) run(ctx context.Context) {
	defer close(s.doneCh)

	// 启动巡检：先提前续期临近过期的 Token，再同步模型目录与账号积分
	s.runStartup(ctx)

	renewTicker := time.NewTicker(1 * time.Minute)
	scanTicker := time.NewTicker(30 * time.Second)
	defer renewTicker.Stop()
	defer scanTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-scanTicker.C:
			_ = s.pool.SyncFromDisk()
		case <-renewTicker.C:
			s.tick(ctx)
		}
	}
}

func (s *Scheduler) runStartup(ctx context.Context) {
	s.renewExpiringTokens(ctx)
	if _, err := s.pool.SyncModels(ctx); err != nil && s.logger != nil {
		s.logger.Debug("Scheduler", "启动模型同步未完成: %v", err)
	}
	s.pool.RefreshAllBalances(ctx, "startup")

	s.mu.Lock()
	now := time.Now()
	s.lastBalanceAt = now
	s.lastModelAt = now
	s.mu.Unlock()
}

func (s *Scheduler) tick(ctx context.Context) {
	cfg := s.cfgMgr.Get()
	s.renewExpiringTokens(ctx)

	now := time.Now()
	balInterval := time.Duration(cfg.Retry.BalanceIntervalMin) * time.Minute
	modelInterval := time.Duration(cfg.Retry.ModelSyncIntervalMin) * time.Minute

	s.mu.Lock()
	needModel := now.Sub(s.lastModelAt) >= modelInterval
	needBalance := now.Sub(s.lastBalanceAt) >= balInterval
	if needModel {
		s.lastModelAt = now
	}
	if needBalance {
		s.lastBalanceAt = now
	}
	s.mu.Unlock()

	if needModel {
		modelCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
		_, _ = s.pool.SyncModels(modelCtx)
		cancel()
	}
	if needBalance {
		n := s.pool.RefreshAllBalances(ctx, "auto")
		if s.logger != nil && n > 0 {
			s.logger.Debug("Scheduler", "后台定时巡检已刷新 %d 个账号的积分与套餐", n)
		}
	}
}

func (s *Scheduler) renewExpiringTokens(ctx context.Context) {
	leadSec := s.cfgMgr.Get().Retry.RenewLeadSec
	if leadSec <= 0 {
		leadSec = 600
	}
	lead := time.Duration(leadSec) * time.Second
	ids := s.pool.AccountsNeedingRenew(lead)
	for i, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if i > 0 {
			var b [4]byte
			jitter := 1500 * time.Millisecond
			if _, err := rand.Read(b[:]); err == nil {
				jitter = time.Second + time.Duration(binary.BigEndian.Uint32(b[:])%2001)*time.Millisecond
			}
			timer := time.NewTimer(jitter)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-s.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		acc, ok := s.pool.GetByID(id)
		if !ok || !acc.IsAutoRenew() {
			continue
		}
		if _, _, err := s.pool.EnsureFreshToken(ctx, id, false, lead); err != nil && s.logger != nil {
			s.logger.Warn("Scheduler", "账号 %s 提前续期失败: %v", id, err)
		}
	}
}
