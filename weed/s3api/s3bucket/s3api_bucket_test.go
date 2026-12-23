package s3bucket

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func Test_verifyBucketName(t *testing.T) {
	invalidS3BucketNames := []string{
		"A9325325b",
		"123.12.153.10",
		"abc214..2",
		"d",
		"aa",
		".ewfs3253543",
		"grehtrry-",
		"----------",
		"x@fdsgr032",
		"filemeta",
	}
	for _, invalidName := range invalidS3BucketNames {
		err := VerifyS3BucketName(invalidName)
		assert.NotNil(t, err)
	}
	validS3BucketName := []string{
		"a9325325b",
		"999.12.153.10",
		"abc214.2",
		"3d3d3d",
		"ewfs3253543",
		"grehtrry-a",
		"0----------0",
		"xafdsgr032",
	}
	for _, invalidName := range validS3BucketName {
		err := VerifyS3BucketName(invalidName)
		assert.Nil(t, err)
	}
}

func TestVerifyNewS3BucketName(t *testing.T) {
	for _, name := range []string{"bücket", "b²cket", "ab٣", "ßbucket", "xn--bucket", "A9325325b", "aa", "filemeta"} {
		assert.Error(t, VerifyNewS3BucketName(name), name)
	}
	for _, name := range []string{"a9325325b", "999.12.153.10", "abc214.2", "grehtrry-a"} {
		assert.NoError(t, VerifyNewS3BucketName(name), name)
	}
	// a bucket created with such a name before stays usable
	for _, name := range []string{"bücket", "b²cket", "ab٣"} {
		assert.NoError(t, VerifyS3BucketName(name), name)
	}
}
