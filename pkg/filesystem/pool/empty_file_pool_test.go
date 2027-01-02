package pool_test

import (
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestEmptyFilePool(t *testing.T) {
	ctrl := gomock.NewController(t)

	holeSource := mock.NewMockHoleSource(ctrl)
	holeSource.EXPECT().Close()
	_, err := pool.EmptyFilePool.NewFile(holeSource, 0)
	require.Equal(t, err, status.Error(codes.ResourceExhausted, "Cannot create file in empty file pool"))
}
