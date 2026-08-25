package pgq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDefaultBackoff(t *testing.T) {
	d1 := defaultBackoff(1)
	require.GreaterOrEqual(t, d1, backoffBase)
	require.Less(t, d1, 2*backoffBase)

	d5 := defaultBackoff(5)
	require.Greater(t, d5, d1)

	dBig := defaultBackoff(100)
	require.LessOrEqual(t, dBig, backoffMax+time.Duration(float64(backoffMax)*backoffJitter))
}
