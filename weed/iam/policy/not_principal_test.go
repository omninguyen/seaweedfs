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
	return evaluateStatementWith(t, statement, principal, nil)
}

func evaluateStatementWith(t *testing.T, statement, principal string, supplied map[string]interface{}) Effect {
	t.Helper()
	var document PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+statement+`]}`), &document))
	require.NoError(t, ValidatePolicyDocument(&document))
	otherwise := EffectAllow
	if document.Statement[0].Effect == "Allow" {
		otherwise = EffectDeny
	}
	requestContext := map[string]interface{}{"principal": principal, "aws:PrincipalArn": principal}
	for key, value := range supplied {
		requestContext[key] = value
	}
	result, err := newMemoryPolicyEngine(t).EvaluatePolicyDocument(context.Background(), &EvaluationContext{
		Principal:      principal,
		Action:         "s3:GetObject",
		Resource:       "arn:aws:s3:::vault/key",
		RequestContext: requestContext,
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

// An Allow whose NotPrincipal variable has no value in the request grants nothing, rather
// than everyone, and a Deny then spares nobody.
func TestNotPrincipalWithUnresolvedVariable(t *testing.T) {
	const pattern = "arn:aws:sts::*:assumed-role/${jwt:team}/*"
	opsTeam, devTeam := map[string]interface{}{"jwt:team": "Ops"}, map[string]interface{}{"jwt:team": "Dev"}
	for name, notPrincipal := range map[string]string{
		"typed":        `{"AWS":"` + pattern + `"}`,
		"in a list":    `{"AWS":["` + notPrincipalAlice + `","` + pattern + `"]}`,
		"plain string": `"` + pattern + `"`,
	} {
		t.Run(name, func(t *testing.T) {
			tail := `"NotPrincipal":` + notPrincipal + `,"Action":"s3:GetObject","Resource":"arn:aws:s3:::vault/*"}`
			allow, deny := `{"Effect":"Allow",`+tail, `{"Effect":"Deny",`+tail
			for _, test := range []struct {
				supplied    map[string]interface{}
				allow, deny Effect
			}{
				{nil, EffectDeny, EffectDeny},
				{opsTeam, EffectDeny, EffectAllow},
				{devTeam, EffectAllow, EffectDeny},
			} {
				assert.Equal(t, test.allow, evaluateStatementWith(t, allow, notPrincipalSession, test.supplied), "Allow with %v", test.supplied)
				assert.Equal(t, test.deny, evaluateStatementWith(t, deny, notPrincipalSession, test.supplied), "Deny with %v", test.supplied)
			}
		})
	}
}

// Each principal type is compared with its own value of the request.
func TestNotPrincipalComparesEachTypeWithItsOwnKey(t *testing.T) {
	const provider = "https://idp.example"
	for name, test := range map[string]struct {
		notPrincipal string
		supplied     map[string]interface{}
		allow        Effect
	}{
		"provider listed":                {`{"Federated":"` + provider + `"}`, map[string]interface{}{"aws:FederatedProvider": provider}, EffectDeny},
		"another provider":               {`{"Federated":"` + provider + `"}`, map[string]interface{}{"aws:FederatedProvider": "https://other.example"}, EffectAllow},
		"provider listed next to a user": {`{"AWS":"` + notPrincipalAlice + `","Federated":"` + provider + `"}`, map[string]interface{}{"aws:FederatedProvider": provider}, EffectDeny},
		"service listed":                 {`{"Service":"worker.example"}`, map[string]interface{}{"aws:PrincipalServiceName": "worker.example"}, EffectDeny},
		"user ARN under Federated":       {`{"Federated":"` + notPrincipalBob + `"}`, map[string]interface{}{"aws:FederatedProvider": provider}, EffectAllow},
	} {
		t.Run(name, func(t *testing.T) {
			allow := `{"Effect":"Allow","NotPrincipal":` + test.notPrincipal + `,"Action":"s3:GetObject","Resource":"arn:aws:s3:::vault/*"}`
			assert.Equal(t, test.allow, evaluateStatementWith(t, allow, notPrincipalBob, test.supplied))
		})
	}
}
