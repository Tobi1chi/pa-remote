package voice

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
)

// Pure-Go Ogg-Opus container framing (RFC 7845) so Go sidecar can transcode
// raw RTP Opus packets <-> PCM via supervised external ffmpeg with CGO_ENABLED=0.

var oggCRCTable [256]uint32

func init() {
	for i := 0; i < 256; i++ {
		r := uint32(i) << 24
		for j := 0; j < 8; j++ {
			if r&0x80000000 != 0 {
				r = (r << 1) ^ 0x04c11db7
			} else {
				r <<= 1
			}
		}
		oggCRCTable[i] = r
	}
}

func oggCRC(page []byte) uint32 {
	var crc uint32
	for _, b := range page {
		crc = (crc << 8) ^ oggCRCTable[byte(crc>>24)^b]
	}
	return crc
}

// OggOpusWriter emits valid Ogg-Opus pages (OpusHead, OpusTags, then one page per Opus RTP packet).
type OggOpusWriter struct {
	w       io.Writer
	serial  uint32
	seq     uint32
	granule uint64
}

func NewOggOpusWriter(w io.Writer, serial uint32, channels byte, sampleRate uint32) (*OggOpusWriter, error) {
	ow := &OggOpusWriter{w: w, serial: serial}
	// Page 0: OpusHead (19 bytes)
	head := make([]byte, 19)
	copy(head[0:8], "OpusHead")
	head[8] = 1        // version
	head[9] = channels // channel count (1 = mono)
	binary.LittleEndian.PutUint16(head[10:12], 312) // pre-skip
	binary.LittleEndian.PutUint32(head[12:16], sampleRate)
	binary.LittleEndian.PutUint16(head[16:18], 0) // output gain
	head[18] = 0                                  // channel mapping family
	if err := ow.writePage(0x02, 0, head); err != nil {
		return nil, err
	}
	// Page 1: OpusTags
	vendor := "pa-remote"
	tags := make([]byte, 8+4+len(vendor)+4)
	copy(tags[0:8], "OpusTags")
	binary.LittleEndian.PutUint32(tags[8:12], uint32(len(vendor)))
	copy(tags[12:12+len(vendor)], vendor)
	if err := ow.writePage(0x00, 0, tags); err != nil {
		return nil, err
	}
	return ow, nil
}

// WritePacket writes one raw Opus packet (default 960 samples = 20ms at 48kHz).
func (ow *OggOpusWriter) WritePacket(opus []byte, samples48k uint64) error {
	if len(opus) == 0 {
		return nil
	}
	if samples48k == 0 {
		samples48k = 960
	}
	ow.granule += samples48k
	return ow.writePage(0x00, ow.granule, opus)
}

func (ow *OggOpusWriter) writePage(headerType byte, granule uint64, payload []byte) error {
	var lacing []byte
	rem := len(payload)
	for rem >= 255 {
		lacing = append(lacing, 255)
		rem -= 255
	}
	lacing = append(lacing, byte(rem))

	page := make([]byte, 27+len(lacing)+len(payload))
	copy(page[0:4], "OggS")
	page[4] = 0 // stream_structure_version
	page[5] = headerType
	binary.LittleEndian.PutUint64(page[6:14], granule)
	binary.LittleEndian.PutUint32(page[14:18], ow.serial)
	binary.LittleEndian.PutUint32(page[18:22], ow.seq)
	ow.seq++
	// bytes 22..26 are CRC (zeroed while computing)
	page[26] = byte(len(lacing))
	copy(page[27:], lacing)
	copy(page[27+len(lacing):], payload)

	crc := oggCRC(page)
	binary.LittleEndian.PutUint32(page[22:26], crc)
	_, err := ow.w.Write(page)
	return err
}

// ReadOggOpusPackets parses an Ogg-Opus stream from r and invokes fn for every raw Opus audio packet
// (automatically skipping the OpusHead and OpusTags header packets).
func ReadOggOpusPackets(r io.Reader, fn func(opusPacket []byte) error) error {
	br := bufio.NewReaderSize(r, 64*1024)
	header := make([]byte, 27)
	var packetBuf []byte
	skippedHeaders := 0

	for {
		if _, err := io.ReadFull(br, header); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if string(header[0:4]) != "OggS" {
			return errors.New("invalid OggS magic")
		}
		numSegs := int(header[26])
		lacing := make([]byte, numSegs)
		if _, err := io.ReadFull(br, lacing); err != nil {
			return err
		}
		total := 0
		for _, seg := range lacing {
			total += int(seg)
		}
		body := make([]byte, total)
		if _, err := io.ReadFull(br, body); err != nil {
			return err
		}

		offset := 0
		for _, seg := range lacing {
			segLen := int(seg)
			packetBuf = append(packetBuf, body[offset:offset+segLen]...)
			offset += segLen
			if segLen < 255 {
				pkt := append([]byte(nil), packetBuf...)
				packetBuf = packetBuf[:0]
				if skippedHeaders < 2 {
					skippedHeaders++
					continue
				}
				if err := fn(pkt); err != nil {
					return err
				}
			}
		}
	}
}
