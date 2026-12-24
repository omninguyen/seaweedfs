package s3api

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Terraform updates a managed policy through CreatePolicyVersion, which has to
// take every document CreatePolicy took.
func TestEmbeddedIamCreatePolicyVersionTakesWhatCreatePolicyTakes(t *testing.T) {
	documents := map[string]string{
		"deny statement":  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:Get*"],"Resource":["arn:aws:s3:::b/*"]},{"Effect":"Deny","Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::b/*"]}]}`,
		"only deny":       `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::b/*"]}]}`,
		"no s3 action":    `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:GetUser"],"Resource":["*"]}]}`,
		"s3tables action": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3tables:GetTable"],"Resource":["*"]}]}`,
	}
	for name, document := range documents {
		t.Run(name, func(t *testing.T) {
			srv := NewEmbeddedIamApiForTest()
			svc := iam.New(session.New())
			create, _ := svc.CreatePolicyRequest(&iam.CreatePolicyInput{PolicyName: aws.String("p"), PolicyDocument: aws.String(document)})
			require.NoError(t, create.Build())
			resp, err := executeEmbeddedIamRequest(srv, create.HTTPRequest, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

			updated := strings.Replace(document, `{"Effect"`, `{"Sid":"New","Effect"`, 1)
			version, _ := svc.CreatePolicyVersionRequest(&iam.CreatePolicyVersionInput{PolicyArn: aws.String("arn:aws:iam:::policy/p"), PolicyDocument: aws.String(updated), SetAsDefault: aws.Bool(true)})
			require.NoError(t, version.Build())
			resp, err = executeEmbeddedIamRequest(srv, version.HTTPRequest, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

			get, _ := svc.GetPolicyVersionRequest(&iam.GetPolicyVersionInput{PolicyArn: aws.String("arn:aws:iam:::policy/p"), VersionId: aws.String("v1")})
			require.NoError(t, get.Build())
			resp, err = executeEmbeddedIamRequest(srv, get.HTTPRequest, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			var got iamGetPolicyVersionResponse
			require.NoError(t, xml.Unmarshal(resp.Body.Bytes(), &got))
			require.NotNil(t, got.GetPolicyVersionResult.PolicyVersion.Document)
			var want, stored policy_engine.PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(updated), &want))
			require.NoError(t, json.Unmarshal([]byte(*got.GetPolicyVersionResult.PolicyVersion.Document), &stored))
			assert.Equal(t, want, stored)
		})
	}
}

// A document no statement of which can be applied keeps being refused, rather
// than replacing the policy in force.
func TestEmbeddedIamCreatePolicyVersionRefusesABrokenDocument(t *testing.T) {
	documents := map[string]string{
		"no statement":   `{"Version":"2012-10-17"}`,
		"empty":          `{"Version":"2012-10-17","Statement":[]}`,
		"unknown effect": `{"Version":"2012-10-17","Statement":[{"Effect":"Maybe","Action":["s3:Get*"],"Resource":["arn:aws:s3:::b/*"]}]}`,
		"no action":      `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Resource":["arn:aws:s3:::b/*"]}]}`,
	}
	for name, document := range documents {
		t.Run(name, func(t *testing.T) {
			srv := NewEmbeddedIamApiForTest()
			svc := iam.New(session.New())
			create, _ := svc.CreatePolicyRequest(&iam.CreatePolicyInput{PolicyName: aws.String("p"), PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:Get*"],"Resource":["arn:aws:s3:::b/*"]}]}`)})
			require.NoError(t, create.Build())
			resp, err := executeEmbeddedIamRequest(srv, create.HTTPRequest, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

			version, _ := svc.CreatePolicyVersionRequest(&iam.CreatePolicyVersionInput{PolicyArn: aws.String("arn:aws:iam:::policy/p"), PolicyDocument: aws.String(document), SetAsDefault: aws.Bool(true)})
			require.NoError(t, version.Build())
			resp, err = executeEmbeddedIamRequest(srv, version.HTTPRequest, nil)
			require.NoError(t, err)
			assert.Equal(t, http.StatusBadRequest, resp.Code)
			assert.Contains(t, resp.Body.String(), "MalformedPolicyDocument")
		})
	}
}
