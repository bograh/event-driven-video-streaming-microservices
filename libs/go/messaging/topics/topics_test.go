package topics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNames(t *testing.T) {
	require.Equal(t, "orders.v1.billing.dlt", DLT("orders.v1", "billing"))
	require.Equal(t, "orders.v1.billing.redrive", Redrive("orders.v1", "billing"))
	require.Equal(t, "orders.v1", Original("orders.v1.billing.redrive", "billing"))
	require.Equal(t, "orders.v1", Original("orders.v1", "billing"))
	require.Equal(t, "orders.v1.other.redrive", Original("orders.v1.other.redrive", "billing"))
}
