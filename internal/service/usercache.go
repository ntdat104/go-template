package service

import (
	"context"
	"time"

	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/pkg/activitylog"
	"github.com/ntdat104/go-template/pkg/timeutil"
	"github.com/ntdat104/go-template/pkg/versioncache"
)

type UserCacheService struct {
	cache    *versioncache.Cache
	activity *activitylog.Logger
	slow     time.Duration
}

func NewUserCacheService(cache *versioncache.Cache, activity *activitylog.Logger) *UserCacheService {
	return &UserCacheService{cache: cache, activity: activity, slow: 3 * time.Second}
}

type UserProfileQuery struct {
	UserID        string `json:"userId"`
	Language      string `json:"language"`
	IncludeDetail bool   `json:"includeDetail"`
}

type UpdateUserProfileInput struct {
	UserID      string `json:"userId"`
	DisplayName string `json:"displayName"`
}

type UserProfile struct {
	UserID        string `json:"userId"`
	DisplayName   string `json:"displayName"`
	Language      string `json:"language"`
	IncludeDetail bool   `json:"includeDetail"`
	LoadedAt      string `json:"loadedAt"`
}

type GlobalSettings struct {
	MaintenanceMode string `json:"maintenanceMode"`
	DefaultLanguage string `json:"defaultLanguage"`
	LoadedAt        string `json:"loadedAt"`
}

func userKey(scope, method string, extra ...any) versioncache.Key {
	return versioncache.Key{Entity: domain.CacheUser.Name, Scope: scope, Method: method, Extra: extra, TTL: domain.CacheUser.TTL}
}

func settingKey(method string, extra ...any) versioncache.Key {
	return versioncache.Key{Entity: domain.CacheSetting.Name, Scope: domain.CacheScopeGlobal, Method: method, Extra: extra, TTL: domain.CacheSetting.TTL}
}

func (s *UserCacheService) GetUserByID(ctx context.Context, userID string) (string, error) {
	return activitylog.Call(ctx, s.activity, "UserCacheService.GetUserByID", userID, func(ctx context.Context) (string, error) {
		return versioncache.Load(ctx, s.cache, userKey(userID, "getUserById"), func(ctx context.Context) (string, error) {
			if err := sleep(ctx, s.slow); err != nil {
				return "", err
			}
			return "User details for ID: " + userID, nil
		})
	})
}

func (s *UserCacheService) UpdateUser(ctx context.Context, userID, newName string) error {
	return activitylog.Run(ctx, s.activity, "UserCacheService.UpdateUser", []string{userID, newName}, func(ctx context.Context) error {
		s.cache.Bump(ctx, domain.CacheUser.Name, userID)
		return nil
	})
}

func (s *UserCacheService) GetUserProfile(ctx context.Context, q UserProfileQuery) (UserProfile, error) {
	return activitylog.Call(ctx, s.activity, "UserCacheService.GetUserProfile", q, func(ctx context.Context) (UserProfile, error) {
		key := userKey(q.UserID, "getUserProfile", q.Language, q.IncludeDetail)
		return versioncache.Load(ctx, s.cache, key, func(ctx context.Context) (UserProfile, error) {
			if err := sleep(ctx, s.slow); err != nil {
				return UserProfile{}, err
			}
			return UserProfile{
				UserID:        q.UserID,
				DisplayName:   "User " + q.UserID,
				Language:      q.Language,
				IncludeDetail: q.IncludeDetail,
				LoadedAt:      timeutil.Format(time.Now()),
			}, nil
		})
	})
}

func (s *UserCacheService) UpdateUserProfile(ctx context.Context, in UpdateUserProfileInput) error {
	return activitylog.Run(ctx, s.activity, "UserCacheService.UpdateUserProfile", in, func(ctx context.Context) error {
		s.cache.Bump(ctx, domain.CacheUser.Name, in.UserID)
		return nil
	})
}

func (s *UserCacheService) GetGlobalSettings(ctx context.Context) (GlobalSettings, error) {
	return activitylog.Call(ctx, s.activity, "UserCacheService.GetGlobalSettings", nil, func(ctx context.Context) (GlobalSettings, error) {
		return versioncache.Load(ctx, s.cache, settingKey("getGlobalSettings"), func(ctx context.Context) (GlobalSettings, error) {
			if err := sleep(ctx, s.slow); err != nil {
				return GlobalSettings{}, err
			}
			return GlobalSettings{MaintenanceMode: "false", DefaultLanguage: "vi", LoadedAt: timeutil.Format(time.Now())}, nil
		})
	})
}

func (s *UserCacheService) GetGlobalSetting(ctx context.Context, key string) (string, error) {
	return activitylog.Call(ctx, s.activity, "UserCacheService.GetGlobalSetting", key, func(ctx context.Context) (string, error) {
		return versioncache.Load(ctx, s.cache, settingKey("getGlobalSetting", key), func(ctx context.Context) (string, error) {
			if err := sleep(ctx, s.slow); err != nil {
				return "", err
			}
			return key + " loaded at " + timeutil.Format(time.Now()), nil
		})
	})
}

func (s *UserCacheService) UpdateGlobalSetting(ctx context.Context, key, value string) error {
	return activitylog.Run(ctx, s.activity, "UserCacheService.UpdateGlobalSetting", []string{key, value}, func(ctx context.Context) error {
		s.cache.Bump(ctx, domain.CacheSetting.Name, domain.CacheScopeGlobal)
		return nil
	})
}
