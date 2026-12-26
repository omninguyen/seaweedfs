package policy

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	notPrincipalAlice   = "arn:aws:iam::000000000000:user/alice"
	notPrincipalBob     = "arn:aws:iam::000000000000:user/bob"
	notPrincipalSession = "arn:aws:sts::000000000000:assumed-role/Ops/night-shift"
)

func evaluateStatementAs(t *testing.T, statement, principal string) Effect {
	t.Helper()
	var document PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+statement+`]}`), &document))
	require.NoError(t, ValidatePolicyDocument(&document))
	otherwise := EffectAllow
	if document.Statement[0].Effect == "Allow" {
		otherwise = EffectDeny
	}
	result, err := newMemoryPolicyEngine(t).EvaluatePolicyDocument(context.Background(), &EvaluationContext{
		Principal: principal,
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::vault/key",
		RequestContext: map[string]interface{}{
			"principal":        principal,
			"aws:PrincipalArn": principal,
		},
	}, "p", &document, otherwise)
	require.NoError(t, err)
	return result.Effect
}

// A statement with NotPrincipal applies to everyone it does not list: an Allow does not
// grant the listed principals, and a Deny leaves them alone.
func TestNotPrincipalTakesTheStatementAwayFromListedPrincipals(t *testing.T) {
	for name, test := range map[string]struct {
		notPrincipal string
		listed       []string
		others       []string
	}{
		"one user":            {`{"AWS":"` + notPrincipalAlice + `"}`, []string{notPrincipalAlice}, []string{notPrincipalBob, notPrincipalSession}},
		"list of users":       {`{"AWS":["` + notPrincipalAlice + `","` + notPrincipalBob + `"]}`, []string{notPrincipalAlice, notPrincipalBob}, []string{notPrincipalSession}},
		"plain string":        {`"` + notPrincipalAlice + `"`, []string{notPrincipalAlice}, []string{notPrincipalBob}},
		"sessions of a role":  {`{"AWS":"arn:aws:sts::*:assumed-role/Ops/*"}`, []string{notPrincipalSession}, []string{notPrincipalAlice}},
		"two principal types": {`{"AWS":"` + notPrincipalAlice + `","Federated":"https://idp.example"}`, []string{notPrincipalAlice}, []string{notPrincipalBob}},
		"everyone":            {`"*"`, []string{notPrincipalAlice, notPrincipalSession}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			tail := `"NotPrincipal":` + test.notPrincipal + `,"Action":"s3:GetObject","Resource":"arn:aws:s3:::vault/*"}`
			allow, deny := `{"Effect":"Allow",`+tail, `{"Effect":"Deny",`+tail
			for _, principal := range test.listed {
				assert.Equal(t, EffectDeny, evaluateStatementAs(t, allow, principal), "Allow must not grant %s", principal)
				assert.Equal(t, EffectAllow, evaluateStatementAs(t, deny, principal), "Deny must not block %s", principal)
			}
			for _, principal := range test.others {
				assert.Equal(t, EffectAllow, evaluateStatementAs(t, allow, principal), "Allow must grant %s", principal)
				assert.Equal(t, EffectDeny, evaluateStatementAs(t, deny, principal), "Deny must block %s", principal)
			}
		})
	}
}

// Next to a Principal, NotPrincipal narrows it, as NotResource narrows Resource.
func TestNotPrincipalNarrowsPrincipal(t *testing.T) {
	statement := `{"Effect":"Allow","Principal":"*","NotPrincipal":{"AWS":"` + notPrincipalAlice + `"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::vault/*"}`
	assert.Equal(t, EffectDeny, evaluateStatementAs(t, statement, notPrincipalAlice))
	assert.Equal(t, EffectAllow, evaluateStatementAs(t, statement, notPrincipalBob))
}
