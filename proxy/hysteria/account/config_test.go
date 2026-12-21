package account

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/protocol"
)

func TestAccountValidation(t *testing.T) {
	for _, a := range []*Account{nil, {}} {
		got, err := a.AsAccount()
		require.Error(t, err)
		require.Nil(t, got)
	}
	var missing *MemoryAccount
	require.False(t, missing.Equals(&MemoryAccount{}))
	require.False(t, (&MemoryAccount{}).Equals(missing))
	require.Nil(t, missing.ToProto())

	v := NewValidator()
	for _, tc := range []struct {
		name string
		user *protocol.MemoryUser
	}{
		{"missing user", nil},
		{"missing account", &protocol.MemoryUser{}},
		{"typed nil", &protocol.MemoryUser{Account: missing}},
		{"wrong type", &protocol.MemoryUser{Account: struct{ protocol.Account }{}}},
		{"empty auth", &protocol.MemoryUser{Account: &MemoryAccount{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, v.Add(tc.user))
			require.False(t, v.NotEmpty())
		})
	}
}

func TestValidatorKeepsRegisteredAccount(t *testing.T) {
	const auth = "01234567-89ab-1234-89ab-0123456789ab"
	a, err := (&Account{Auth: auth}).AsAccount()
	require.NoError(t, err)
	user := &protocol.MemoryUser{Account: a, Email: "first"}
	v := NewValidator()
	require.NoError(t, v.Add(user))
	err = v.Add(&protocol.MemoryUser{Account: a, Email: "second"})
	require.Error(t, err)
	require.NotContains(t, err.Error(), auth)
	const variant = "01234567-89AB-5678-89AB-0123456789AB"
	require.Error(t, v.Add(&protocol.MemoryUser{Account: &MemoryAccount{Auth: variant}, Email: "second"}))
	require.Equal(t, user.Email, v.Get(variant).Email)
	require.EqualValues(t, 0x5678, v.Get(variant).Account.(*MemoryAccount).VR)
	require.Same(t, user, v.Get(auth))
	require.EqualValues(t, 0x1234, a.(*MemoryAccount).VR)
	require.NoError(t, v.DelByEmail(user.Email))
	require.Nil(t, v.Get(auth))
}
