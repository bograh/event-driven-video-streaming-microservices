// Package topic names the topics Media Processing consumes and produces (spec §3.2).
package topic

const (
	VideoUploaded        = "video.video-uploaded.v1"
	VideoDeleted         = "video.video-deleted.v1"
	TranscodingCompleted = "media-processing.transcoding-completed.v1"
	TranscodingFailed    = "media-processing.transcoding-failed.v1"
	ThumbnailGenerated   = "media-processing.thumbnail-generated.v1"
	ThumbnailFailed      = "media-processing.thumbnail-failed.v1"
)
