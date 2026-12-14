// Package waitpolicy scopes HTTP readiness restrictions to native Compose waits.
package waitpolicy

import "context"

type nativeComposeKey struct{}

// NativeCompose propagates the policy through nested wait strategies.
func NativeCompose(ctx context.Context) context.Context {
	return context.WithValue(ctx, nativeComposeKey{}, true)
}

func IsNativeCompose(ctx context.Context) bool {
	return ctx.Value(nativeComposeKey{}) == true
}
