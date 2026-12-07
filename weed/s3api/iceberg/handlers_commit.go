package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// handleUpdateTable commits updates to a table.
// Implements the Iceberg REST Catalog commit protocol.
func (s *Server) handleUpdateTable(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	tableName := vars["table"]

	if len(namespace) == 0 || tableName == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace and table name are required")
		return
	}

	commit, reqErr := parseTableCommit(r.Body)
	if reqErr != nil {
		writeError(w, reqErr.status, reqErr.errType, reqErr.message)
		return
	}
	result, reqErr := s.commitTable(r.Context(), getBucketFromPrefix(r), namespace, tableName, s3_constants.GetIdentityNameFromContext(r), commit)
	if reqErr != nil {
		writeError(w, reqErr.status, reqErr.errType, reqErr.message)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// TableCommit is a commit to one table: the requirements it asserts against
// the table's current metadata and the updates it applies on top. A commit
// sent to the REST endpoint also keeps its updates as sent, which manifest
// repair rewrites and a staged create is matched by, and the statistics
// updates iceberg-go does not decode.
type TableCommit struct {
	Requirements table.Requirements
	Updates      table.Updates

	rawUpdates        []json.RawMessage
	statisticsUpdates []statisticsUpdate
}

// parseTableCommit reads the body of a REST table commit.
func parseTableCommit(body io.Reader) (*TableCommit, *icebergRequestError) {
	// Parse commit request and keep statistics updates separate because iceberg-go v0.4.0
	// does not decode set/remove-statistics update actions yet.
	var raw struct {
		Identifier   *TableIdentifier  `json:"identifier,omitempty"`
		Requirements json.RawMessage   `json:"requirements"`
		Updates      []json.RawMessage `json:"updates"`
	}
	if err := json.NewDecoder(body).Decode(&raw); err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid request body: " + err.Error()}
	}

	commit := &TableCommit{rawUpdates: raw.Updates}
	if len(raw.Requirements) > 0 {
		normalized, err := normalizeRequirements(raw.Requirements)
		if err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid requirements: " + err.Error()}
		}
		if err := json.Unmarshal(normalized, &commit.Requirements); err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid requirements: " + err.Error()}
		}
	}
	if len(raw.Updates) > 0 {
		var err error
		commit.Updates, commit.statisticsUpdates, err = parseCommitUpdates(raw.Updates)
		if err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid updates: " + err.Error()}
		}
	}
	return commit, nil
}

// CommitTable commits to the table tableName in namespace of the table bucket
// bucketName for a caller inside the process, such as PutRows. Every attempt
// reloads the table and checks the requirements against it; a commit that loses
// the race with another writer is retried a few times, then refused with
// CommitFailedException, as is a snapshot built on metadata another commit has
// since moved. A missing table is created only when a requirement is
// assert-create and stage-create is enabled: matching a staged create needs the
// updates exactly as a REST client sent them.
//
// The S3 Tables layer authorizes each read and write of the commit for
// identityName, with the identity ctx carries:
//   - ctx carries the authenticated identity of identityName, whose actions and
//     claims the policy evaluation reads, or no identity at all;
//   - identityName is never a name a client chose: with no identity in ctx, the
//     name alone is the principal, and the admin account's name is let through
//     every check, explicit Deny included;
//   - the name is recorded into the request's identity holder in ctx, which an
//     audit logger reads, so a caller holding a request's ctx passes that
//     request's own identity name.
//
// It returns the answer, or a RequestError carrying the status and the Iceberg
// error type the REST endpoint responds with.
func (s *Server) CommitTable(ctx context.Context, bucketName string, namespace []string, tableName, identityName string, commit *TableCommit) (*CommitTableResponse, error) {
	switch {
	case commit == nil:
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "A commit is required"}
	case bucketName == "":
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Table bucket is required"}
	case len(namespace) == 0 || tableName == "":
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Namespace and table name are required"}
	case slices.Contains(commit.Requirements, nil) || slices.Contains(commit.Updates, nil):
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "A commit holds no nil requirement or update"}
	}
	result, reqErr := s.commitTable(ctx, bucketName, namespace, tableName, identityName, commit)
	if reqErr != nil {
		return nil, reqErr
	}
	return result, nil
}

// commitTable is CommitTable for callers that have checked its arguments,
// returning the endpoint's error as is.
func (s *Server) commitTable(ctx context.Context, bucketName string, namespace []string, tableName, identityName string, commit *TableCommit) (*CommitTableResponse, *icebergRequestError) {
	bucketARN := buildTableBucketARN(bucketName)
	updates, rawUpdates, statisticsUpdates := commit.Updates, commit.rawUpdates, commit.statisticsUpdates

	// Manifest repair runs once, as soon as the table location is known; on
	// commit retries the updates already reference the repaired files. Repair
	// is best effort end to end: the originals parsed already, so a repair
	// that fails to re-parse is discarded rather than failing the commit.
	manifestsRepaired := false
	repairManifests := func(location string) {
		if manifestsRepaired {
			return
		}
		manifestsRepaired = true
		repaired, changed := s.repairAddSnapshotManifests(ctx, location, rawUpdates)
		if !changed {
			return
		}
		repairedUpdates, repairedStatistics, err := parseCommitUpdates(repaired)
		if err != nil {
			glog.Warningf("Iceberg: repaired updates failed to parse, keeping originals: %v", err)
			return
		}
		rawUpdates = repaired
		updates = repairedUpdates
		statisticsUpdates = repairedStatistics
	}

	maxCommitAttempts := 3
	generatedLegacyUUID := uuid.New()
	stageCreateEnabled := isStageCreateEnabled()
	for attempt := 1; ; attempt++ {
		getReq := &s3tables.GetTableRequest{
			TableBucketARN: bucketARN,
			Namespace:      namespace,
			Name:           tableName,
		}
		var getResp s3tables.GetTableResponse

		err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			mgrClient := s3tables.NewManagerClient(client)
			return s.tablesManager.Execute(ctx, mgrClient, "GetTable", getReq, &getResp, identityName)
		})
		if err != nil {
			if isS3TablesNotFound(err) {
				location := placeNewEntry(bucketName, path.Join(flattenNamespacePath(namespace), tableName+"-"+uuid.New().String()))
				tableUUID := generatedLegacyUUID
				baseMetadataVersion := 0
				baseMetadataLocation := ""
				var baseMetadata table.Metadata

				var latestMarker *stageCreateMarker
				// only the caller's own stage, matched by its assign-uuid
				if stagedUUID := assignedTableUUID(rawUpdates); stageCreateEnabled && stagedUUID != "" {
					var markerErr error
					latestMarker, markerErr = s.loadLatestStageCreateMarker(ctx, bucketName, namespace, tableName, stagedUUID)
					if markerErr != nil {
						return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to load stage-create marker: " + markerErr.Error()}
					}
				}
				if latestMarker != nil {
					if latestMarker.Location != "" {
						location = strings.TrimSuffix(latestMarker.Location, "/")
					}
					if latestMarker.TableUUID != "" {
						if parsedUUID, parseErr := uuid.Parse(latestMarker.TableUUID); parseErr == nil {
							tableUUID = parsedUUID
						}
					}

					stagedMetadataLocation := latestMarker.StagedMetadataLocation
					if stagedMetadataLocation == "" {
						stagedMetadataLocation = fmt.Sprintf("%s/metadata/v1.metadata.json", strings.TrimSuffix(location, "/"))
					}
					stagedLocation := tableLocationFromMetadataLocation(stagedMetadataLocation)
					stagedFileName := path.Base(stagedMetadataLocation)
					stagedBucket, stagedPath, parseLocationErr := parseS3Location(stagedLocation)
					if parseLocationErr != nil {
						return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid staged metadata location: " + parseLocationErr.Error()}
					}
					if err := confineMetadataLocation(stagedBucket, stagedPath, bucketName); err != nil {
						return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
					}
					stagedMetadataBytes, loadErr := s.loadMetadataFile(ctx, stagedBucket, stagedPath, stagedFileName)
					if loadErr != nil {
						// a staged create's empty placeholder is no template
						if !errors.Is(loadErr, filer_pb.ErrNotFound) && !errors.Is(loadErr, errEmptyMetadataFile) {
							return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to load staged metadata: " + loadErr.Error()}
						}
					} else if len(stagedMetadataBytes) > 0 {
						stagedMetadata, parseErr := table.ParseMetadataBytes(stagedMetadataBytes)
						if parseErr != nil {
							return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to parse staged metadata: " + parseErr.Error()}
						}
						// Staged metadata is only a template for table creation; commit starts from version 1.
						baseMetadata = stagedMetadata
						baseMetadataLocation = ""
						baseMetadataVersion = 0
						if stagedMetadata.TableUUID() != uuid.Nil {
							tableUUID = stagedMetadata.TableUUID()
						}
					}
				}

				hasAssertCreate := hasAssertCreateRequirement(commit.Requirements)
				hasStagedTemplate := baseMetadata != nil
				if !(stageCreateEnabled && (hasAssertCreate || hasStagedTemplate)) {
					return nil, &icebergRequestError{http.StatusNotFound, "NoSuchTableException", fmt.Sprintf("Table does not exist: %s", tableName)}
				}
				var stagedAt time.Time
				if latestMarker != nil {
					stagedAt, _ = time.Parse(time.RFC3339Nano, latestMarker.CreatedAt)
				}
				authCtx := ctx
				if !stagedAt.IsZero() {
					authCtx = s3tables.WithTableStagedAt(authCtx, stagedAt)
				}
				// From here the commit creates the table, writing its metadata
				// file before the create that authorizes it. The gate takes a
				// metadata file's location, as that create passes it.
				if authErr := s.authorizeCreateTable(authCtx, bucketARN, namespace, tableName, identityName, location+"/metadata/v1.metadata.json"); authErr != nil {
					return nil, managerRequestError(authErr)
				}

				for _, requirement := range commit.Requirements {
					validateAgainst := table.Metadata(nil)
					if hasStagedTemplate && requirement.GetType() != requirementAssertCreate {
						validateAgainst = baseMetadata
					}
					if requirementErr := requirement.Validate(validateAgainst); requirementErr != nil {
						return nil, &icebergRequestError{http.StatusConflict, "CommitFailedException", "Requirement failed: " + requirementErr.Error()}
					}
				}

				if baseMetadata == nil {
					var buildErr error
					if baseMetadata, buildErr = newTableMetadata(tableUUID, location, nil, nil, nil, nil); buildErr != nil {
						glog.Errorf("Iceberg: CommitTable placeholder metadata for %s: %v", tableName, buildErr)
						return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to build current metadata"}
					}
				}

				createBucket, createPath, createLocErr := parseS3Location(location)
				if createLocErr != nil {
					return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid table location: " + createLocErr.Error()}
				}
				if err := confineMetadataLocation(createBucket, createPath, bucketName); err != nil {
					return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
				}

				repairManifests(location)

				result, reqErr := s.finalizeCreateOnCommit(ctx, createOnCommitInput{
					bucketARN:         bucketARN,
					markerBucket:      bucketName,
					namespace:         namespace,
					tableName:         tableName,
					identityName:      identityName,
					location:          location,
					tableUUID:         tableUUID,
					baseMetadata:      baseMetadata,
					baseMetadataLoc:   baseMetadataLocation,
					baseMetadataVer:   baseMetadataVersion,
					updates:           updates,
					statisticsUpdates: statisticsUpdates,
					stagedAt:          stagedAt,
				})
				if reqErr != nil {
					return nil, reqErr
				}
				return result, nil
			}
			glog.V(1).Infof("Iceberg: CommitTable GetTable error: %v", err)
			return nil, managerRequestError(err)
		}
		if reqErr := s.authorizeCommit(ctx, bucketARN, namespace, tableName, identityName); reqErr != nil {
			return nil, reqErr
		}
		if reqErr := refuseCatalogOnlyCommit(getResp, tableName); reqErr != nil {
			return nil, reqErr
		}

		location := tableLocation(getResp, bucketName, namespace, tableName)
		locBucket, locPath, locErr := parseS3Location(location)
		if locErr != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid table location: " + locErr.Error()}
		}
		if err := confineMetadataLocation(locBucket, locPath, bucketName); err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
		}
		tableUUID := uuid.Nil
		if getResp.Metadata != nil && getResp.Metadata.Iceberg != nil && getResp.Metadata.Iceberg.TableUUID != "" {
			if parsed, parseErr := uuid.Parse(getResp.Metadata.Iceberg.TableUUID); parseErr == nil {
				tableUUID = parsed
			}
		}

		currentBytes, err := s.currentMetadataBytes(ctx, getResp, bucketName)
		if err != nil {
			glog.Errorf("Iceberg: CommitTable load current metadata for %s: %v", tableName, err)
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to load current metadata"}
		}
		var currentMetadata table.Metadata
		if len(currentBytes) > 0 {
			cached, parseErr := tableMetadataCache.parse(bucketName, getResp.MetadataLocation, currentBytes)
			if parseErr != nil {
				glog.Errorf("Iceberg: Failed to parse current metadata for %s: %v", tableName, parseErr)
				return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to parse current metadata"}
			}
			currentMetadata = cached.parsed
			// A record that kept only a metadata location carries no UUID of
			// its own; the one in its metadata file is the table's.
			if tableUUID == uuid.Nil {
				tableUUID = currentMetadata.TableUUID()
			}
		}
		if tableUUID == uuid.Nil {
			tableUUID = generatedLegacyUUID
		}
		if currentMetadata == nil {
			currentMetadata, err = newTableMetadata(tableUUID, location, nil, nil, nil, nil)
			if err != nil {
				glog.Errorf("Iceberg: CommitTable placeholder metadata for %s: %v", tableName, err)
				return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to build current metadata"}
			}
		}
		// the stored UUID follows the metadata the commit builds on, not a
		// record's that disagrees with it
		if u := currentMetadata.TableUUID(); u != uuid.Nil {
			tableUUID = u
		}

		for _, requirement := range commit.Requirements {
			if err := requirement.Validate(currentMetadata); err != nil {
				return nil, &icebergRequestError{http.StatusConflict, "CommitFailedException", "Requirement failed: " + err.Error()}
			}
		}

		repairManifests(location)
		if reqErr := refuseStaleSnapshots(currentMetadata, updates); reqErr != nil {
			return nil, reqErr
		}

		builder, err := table.MetadataBuilderFromBase(currentMetadata, getResp.MetadataLocation)
		if err != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to create metadata builder: " + err.Error()}
		}
		for _, update := range updates {
			if err := update.Apply(builder); err != nil {
				return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to apply update: " + err.Error()}
			}
		}

		newMetadata, err := builder.Build()
		if err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to build new metadata: " + err.Error()}
		}
		if reqErr := keepsLocation(currentMetadata, newMetadata); reqErr != nil {
			return nil, reqErr
		}

		metadataVersion := getResp.MetadataVersion + 1
		metadataFileName := fmt.Sprintf("v%d.metadata.json", metadataVersion)
		newMetadataLocation := fmt.Sprintf("%s/metadata/%s", strings.TrimSuffix(location, "/"), metadataFileName)

		metadataBytes, err := json.Marshal(newMetadata)
		if err != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to serialize metadata: " + err.Error()}
		}
		// iceberg-go does not currently support set/remove-statistics updates in MetadataBuilder.
		// Patch the encoded metadata JSON and parse it back to keep the response object consistent.
		metadataBytes, err = applyStatisticsUpdates(metadataBytes, statisticsUpdates)
		if err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to apply statistics updates: " + err.Error()}
		}
		metadataBytes = refreshDefaultNameMapping(metadataBytes, newMetadata)
		// Same spec-compliance fixup we apply on create-table; ensures
		// v{N}.metadata.json files written during commit are also readable by
		// strict Iceberg clients reading directly from S3, and that the
		// FullMetadata persisted in S3Tables stays consistent.
		metadataBytes = ensureMetadataSpecCompliance(metadataBytes)
		newMetadata, err = table.ParseMetadataBytes(metadataBytes)
		if err != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to parse committed metadata: " + err.Error()}
		}

		metadataBucket, metadataPath, err := parseS3Location(location)
		if err != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid table location: " + err.Error()}
		}
		if err := confineMetadataLocation(metadataBucket, metadataPath, bucketName); err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
		}
		metadataFileName, newMetadataLocation, err = s.stageCommitMetadata(ctx, metadataBucket, metadataPath, location, metadataFileName, metadataBytes)
		if err != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to save metadata file: " + err.Error()}
		}

		updateReq := &s3tables.UpdateTableRequest{
			TableBucketARN: bucketARN,
			Namespace:      namespace,
			Name:           tableName,
			VersionToken:   getResp.VersionToken,
			Metadata: &s3tables.TableMetadata{
				Iceberg: &s3tables.IcebergMetadata{
					TableUUID: tableUUID.String(),
				},
				FullMetadata: metadataBytes,
			},
			MetadataVersion:  metadataVersion,
			MetadataLocation: newMetadataLocation,
		}
		fitUpdateTableRequest(updateReq)

		err = s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			mgrClient := s3tables.NewManagerClient(client)
			return s.tablesManager.Execute(ctx, mgrClient, "UpdateTable", updateReq, nil, identityName)
		})
		if err == nil {
			tableMetadataCache.remember(bucketName, newMetadataLocation, metadataBytes, newMetadata, getResp.MetadataLocation)
			result := &CommitTableResponse{
				MetadataLocation: newMetadataLocation,
				Metadata:         newMetadata,
			}
			return result, nil
		}

		if isS3TablesConflict(err) {
			if cleanupErr := s.deleteMetadataFile(ctx, metadataBucket, metadataPath, metadataFileName); cleanupErr != nil {
				glog.V(1).Infof("Iceberg: failed to cleanup metadata file %s on conflict: %v", newMetadataLocation, cleanupErr)
			}
			if attempt < maxCommitAttempts {
				glog.V(1).Infof("Iceberg: CommitTable conflict for %s (attempt %d/%d), retrying", tableName, attempt, maxCommitAttempts)
				sleepBeforeCommitRetry(attempt)
				continue
			}
			return nil, &icebergRequestError{http.StatusConflict, "CommitFailedException", "Version token mismatch"}
		}

		// A refused update wrote nothing. Any other failure, a fault or a lost
		// reply, may have landed the update, and then the table names the
		// staged file: leave it to orphan removal rather than delete what the
		// table may read.
		if registrationRefused(err) {
			if cleanupErr := s.deleteMetadataFile(ctx, metadataBucket, metadataPath, metadataFileName); cleanupErr != nil {
				glog.V(1).Infof("Iceberg: failed to cleanup metadata file %s after update failure: %v", newMetadataLocation, cleanupErr)
			}
		} else {
			glog.Warningf("Iceberg: CommitTable %s: the update of %s failed with an unknown outcome, keeping %s: %v", tableName, bucketARN, newMetadataLocation, err)
		}
		logManagerError("CommitTable UpdateTable", err)
		return nil, managerRequestError(err)
	}
}

// refuseStaleSnapshots refuses, as a lost race, a snapshot built on metadata
// another commit has since moved: its sequence number is not past the table's
// last one, or, on a v3 table, its first-row-id is behind the table's
// next-row-id. iceberg-go checks the sequence number only for a snapshot with a
// parent, as Iceberg Java does, so a first snapshot on main would land with a
// sequence number a commit to another branch already took; and it refuses a
// stale first-row-id as a bad update. Both answer 409 CommitFailedException,
// the signal to rebuild on fresh metadata, whatever requirements the commit
// asserted.
func refuseStaleSnapshots(base table.Metadata, updates table.Updates) *icebergRequestError {
	version := base.Version()
	lastSequenceNumber, nextRowID := base.LastSequenceNumber(), base.NextRowID()
	bad := func(format string, args ...any) *icebergRequestError {
		return &icebergRequestError{http.StatusBadRequest, "BadRequestException", fmt.Sprintf(format, args...)}
	}
	stale := func(format string, args ...any) *icebergRequestError {
		return &icebergRequestError{http.StatusConflict, "CommitFailedException", fmt.Sprintf(format, args...)}
	}
	for _, update := range updates {
		switch update.Action() {
		case table.UpdateUpgradeFormatVersion:
			// the snapshots after it in the commit land on the new version
			if upgraded, err := upgradedFormatVersion(update); err != nil {
				return bad("Invalid upgrade-format-version update: %v", err)
			} else if upgraded > version {
				version = upgraded
			}
			continue
		case table.UpdateAddSnapshot:
		default:
			continue
		}
		snapshot, err := addedSnapshot(update)
		if err != nil {
			return bad("Invalid add-snapshot update: %v", err)
		}
		if version < 2 {
			continue
		}
		switch {
		case snapshot.SequenceNumber < 0:
			return bad("Snapshot %d has a negative sequence number %d", snapshot.SnapshotID, snapshot.SequenceNumber)
		case snapshot.FirstRowID != nil && *snapshot.FirstRowID < 0:
			return bad("Snapshot %d has a negative first-row-id %d", snapshot.SnapshotID, *snapshot.FirstRowID)
		case snapshot.AddedRows != nil && *snapshot.AddedRows < 0:
			return bad("Snapshot %d has a negative added-rows %d", snapshot.SnapshotID, *snapshot.AddedRows)
		case snapshot.SequenceNumber <= lastSequenceNumber:
			return stale("Snapshot %d has sequence number %d, not past the table's last sequence number %d", snapshot.SnapshotID, snapshot.SequenceNumber, lastSequenceNumber)
		}
		lastSequenceNumber = snapshot.SequenceNumber
		if version < 3 {
			continue
		}
		if snapshot.FirstRowID == nil {
			if snapshot.AddedRows == nil {
				// built on the table before it moved to format v3
				return stale("Snapshot %d carries no row lineage, which the table's format v3 needs", snapshot.SnapshotID)
			}
			continue // added-rows without first-row-id: a bad update, which applying it refuses
		}
		if *snapshot.FirstRowID < nextRowID {
			return stale("Snapshot %d has first-row-id %d, behind the table's next-row-id %d", snapshot.SnapshotID, *snapshot.FirstRowID, nextRowID)
		}
		if snapshot.AddedRows != nil {
			if *snapshot.AddedRows > math.MaxInt64-nextRowID {
				return bad("Snapshot %d adds %d rows past next-row-id %d, beyond the row ids there are", snapshot.SnapshotID, *snapshot.AddedRows, nextRowID)
			}
			// as iceberg-go moves the table's next-row-id
			nextRowID += *snapshot.AddedRows
		}
	}
	return nil
}

// upgradedFormatVersion reads the version an upgrade-format-version update
// moves the table to, in its REST form.
func upgradedFormatVersion(update table.Update) (int, error) {
	raw, err := json.Marshal(update)
	if err != nil {
		return 0, err
	}
	var parsed struct {
		FormatVersion int `json:"format-version"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return 0, err
	}
	return parsed.FormatVersion, nil
}

// addedSnapshot reads the snapshot of an add-snapshot update in its REST form,
// since iceberg-go does not export the update's type.
func addedSnapshot(update table.Update) (*table.Snapshot, error) {
	raw, err := json.Marshal(update)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Snapshot *table.Snapshot `json:"snapshot"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	if parsed.Snapshot == nil {
		return nil, errors.New("no snapshot")
	}
	return parsed.Snapshot, nil
}
