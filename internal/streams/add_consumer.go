package streams

import (
	"errors"
	"strings"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// testHookBeforeGetTrack lets tests hold an admission between the media match and
// the track selection (nil in production).
var testHookBeforeGetTrack func()

func (s *Stream) AddConsumer(cons core.Consumer) (err error) {
	// support for multiple simultaneous pending from different consumers
	consN := s.pending.Add(1) - 1

	// one snapshot of the producer list for the whole attach: publishers can
	// register and leave meanwhile
	producers := s.producerList()
	var prodErrors = make([]error, len(producers))
	var prodMedias []*core.Media
	var prodStarts []*Producer
	held := map[*Producer]bool{}
	var accepted []*core.Receiver
	defer func() {
		for prod := range held {
			prod.release()
		}
		if s.pending.Add(-1) == 0 {
			s.stopProducers()
		}
	}()

	// Step 1. Get consumer medias
	consMedias := cons.GetMedias()
	for _, consMedia := range consMedias {
		log.Trace().Msgf("[streams] check cons=%d media=%s", consN, consMedia)

		// the explicit control this attach selected and could not be served on
		// (stale or shared): other producers serve this media with that control only
		wantControl := ""

	producers:
		for prodN, prod := range producers {
			// check for loop request, ex. `camera1: ffmpeg:camera1`
			if info, ok := cons.(core.Info); ok && prod.URL() == info.GetSource() {
				log.Trace().Msgf("[streams] skip cons=%d prod=%d", consN, prodN)
				continue
			}

			if prodErrors[prodN] != nil {
				log.Trace().Msgf("[streams] skip cons=%d prod=%d", consN, prodN)
				continue
			}

			// From here this attach is admitted to the producer: it is not disposed
			// as idle until the reader is bound and the producer started (the last
			// reader's removal and this admission decide under one lock). A producer
			// that is being disposed is waited for by Dial, which then dials again.
			if !held[prod] {
				admitted := false
				for attempt := 0; attempt < 5 && !admitted; attempt++ {
					if err = prod.Dial(); err != nil {
						break
					}
					admitted = prod.hold()
				}
				if err != nil {
					log.Trace().Err(err).Msgf("[streams] dial cons=%d prod=%d", consN, prodN)
					prodErrors[prodN] = err
					continue
				}
				if !admitted {
					prodErrors[prodN] = errors.New("producer was disposed")
					continue
				}
				held[prod] = true
			}

			// Step 2. Get producer medias (not tracks yet)
			offered := prod.GetMedias()
			var selected *core.Media
			if wantControl != "" {
				selected = fallbackControl(offered, consMedia, wantControl)
			}
			for _, prodMedia := range offered {
				log.Trace().Msgf("[streams] check cons=%d prod=%d media=%s", consN, prodN, prodMedia)
				prodMedias = append(prodMedias, prodMedia)

				if wantControl != "" && prodMedia != selected {
					continue // not the control the attach selected
				}

				// Step 3. Match consumer/producer codecs list
				prodCodec, consCodec := prodMedia.MatchMedia(consMedia)
				if prodCodec == nil {
					continue
				}

				var track *core.Receiver

				switch prodMedia.Direction {
				case core.DirectionRecvonly:
					log.Trace().Msgf("[streams] match cons=%d <= prod=%d", consN, prodN)

					// Step 4. Get recvonly track from producer
					if testHookBeforeGetTrack != nil {
						testHookBeforeGetTrack()
					}
					if track, err = prod.GetTrack(prodMedia, prodCodec); err != nil {
						log.Info().Err(err).Msg("[streams] can't get track")
						prodErrors[prodN] = err
						if requiresFallback(err) {
							// the control this attach selected cannot be served on its own
							// (shared with another control, or no longer offered by the current
							// connection): no other control of the same producer is substituted
							// for it, and the predecessor's remaining media list is not resumed;
							// the selected control is carried to the other producers
							if wantControl == "" {
								wantControl = prodMedia.ID
							}
							continue producers
						}
						continue
					}
					if err = admitTrack(cons, consMedia, consCodec, track); err != nil {
						log.Info().Err(err).Msg("[streams] can't add track")
						if errors.Is(err, errDiscardConsumer) {
							discardConsumer(cons)
							return err
						}
						if errors.Is(err, errClosedTrack) {
							prodErrors[prodN] = err
							if wantControl == "" {
								wantControl = prodMedia.ID
							}
							continue producers
						}
						continue
					}
					accepted = append(accepted, track)

				case core.DirectionSendonly:
					log.Trace().Msgf("[streams] match cons=%d => prod=%d", consN, prodN)

					// Step 4. Get recvonly track from consumer (backchannel)
					if track, err = cons.(core.Producer).GetTrack(consMedia, consCodec); err != nil {
						log.Info().Err(err).Msg("[streams] can't get track")
						continue
					}
					// Step 5. Add track to producer
					if err = prod.AddTrack(prodMedia, prodCodec, track); err != nil {
						log.Info().Err(err).Msg("[streams] can't add track")
						prodErrors[prodN] = err
						if requiresFallback(err) {
							if wantControl == "" {
								wantControl = prodMedia.ID
							}
							continue producers
						}
						continue
					}
				}

				prodStarts = append(prodStarts, prod)

				if !consMedia.MatchAll() {
					break producers
				}
			}
		}
	}

	if len(prodStarts) == 0 {
		return formatError(consMedias, prodMedias, prodErrors)
	}

	// A previously accepted track can disappear while another AddTrack is
	// negotiating. Its slot may already precede other advertised slots.
	for _, track := range accepted {
		if track.Terminal() {
			discardConsumer(cons)
			return errDiscardConsumer
		}
	}

	s.mu.Lock()
	s.consumers = append(s.consumers, cons)
	s.mu.Unlock()

	// there may be duplicates, but that's not a problem
	for _, prod := range prodStarts {
		prod.start()
	}

	return nil
}

var (
	errClosedTrack     = errors.New("streams: track closed")
	errDiscardConsumer = errors.New("streams: track withdrawn during admission, consumer closed")
)

// Some subscribers share their control connection with other media sessions.
func discardConsumer(cons core.Consumer) {
	if local, ok := cons.(interface{ AbortAdmission() }); ok {
		local.AbortAdmission()
		return
	}
	_ = cons.Stop()
}

// admitTrack distinguishes a reusable consumer from a protocol that must
// abandon the whole response. Callers retain ownership of its transport.
func admitTrack(cons core.Consumer, media *core.Media, codec *core.Codec, track *core.Receiver) error {
	if track.Terminal() {
		return errClosedTrack
	}
	if staged, ok := cons.(core.StagedTrackConsumer); ok {
		view, commit := track.StageSenders()
		if err := cons.AddTrack(media, codec, view); err != nil {
			if track.Terminal() {
				return errDiscardConsumer
			}
			return err
		}
		if track.Terminal() {
			if staged.RollbackStagedTrack() {
				return errClosedTrack
			}
			return errDiscardConsumer
		}
		commit()
		return nil
	}

	err := cons.AddTrack(media, codec, track)
	if !track.Terminal() {
		return err
	}
	if err == nil {
		if undo, ok := cons.(interface{ RollbackTrack(*core.Receiver) }); ok {
			undo.RollbackTrack(track)
			return errClosedTrack
		}
	}
	return errDiscardConsumer
}

// These errors invalidate the selected control on this incarnation.
func requiresFallback(err error) bool {
	return errors.Is(err, errSharedControl) || errors.Is(err, errStaleMedia) || errors.Is(err, errUnavailable)
}

// fallbackControl preserves an explicit choice across producers. A fallback
// with a single compatible, unnamed track also has an unambiguous default.
func fallbackControl(offered []*core.Media, request *core.Media, id string) *core.Media {
	var selected, sole *core.Media
	matches := 0
	for _, m := range offered {
		if codec, _ := m.MatchMedia(request); codec == nil {
			continue
		}
		matches++
		sole = m
		if m.ID == id {
			if selected != nil {
				return nil
			}
			selected = m
		}
	}
	if selected == nil && matches == 1 && sole.ID == "" {
		return sole
	}
	return selected
}

func formatError(consMedias, prodMedias []*core.Media, prodErrors []error) error {
	// 1. Return errors if any not nil
	var text string

	for _, err := range prodErrors {
		if err != nil {
			text = appendString(text, err.Error())
		}
	}

	if len(text) != 0 {
		return errors.New("streams: " + text)
	}

	// 2. Return "codecs not matched"
	if prodMedias != nil {
		var prod, cons string

		for _, media := range prodMedias {
			if media.Direction == core.DirectionRecvonly {
				for _, codec := range media.Codecs {
					prod = appendString(prod, media.Kind+":"+codec.PrintName())
				}
			}
		}

		for _, media := range consMedias {
			if media.Direction == core.DirectionSendonly {
				for _, codec := range media.Codecs {
					cons = appendString(cons, media.Kind+":"+codec.PrintName())
				}
			}
		}

		return errors.New("streams: codecs not matched: " + prod + " => " + cons)
	}

	// 3. Return unknown error
	return errors.New("streams: unknown error")
}

func appendString(s, elem string) string {
	if strings.Contains(s, elem) {
		return s
	}
	if len(s) == 0 {
		return elem
	}
	return s + ", " + elem
}
