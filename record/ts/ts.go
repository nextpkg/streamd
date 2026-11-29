package ts

import (
	"bytes"

	"github.com/nextpkg/goav/amf"
	"github.com/nextpkg/streamd/base"
	"github.com/nextpkg/streamd/config"
	"github.com/nextpkg/streamd/container/ts"
	"github.com/nextpkg/streamd/internal/logging"
	"github.com/nextpkg/streamd/packet"
	"github.com/nextpkg/streamd/record/storage"
	"github.com/nextpkg/streamd/rtmp/core"
)

// cache TS元数据
type cache struct {
	isKeyframe  bool
	composition uint32
	splitPTS    uint32
}

// Stream 将流录制为TS格式, 每隔一段时间会切片
type Stream struct {
	*core.Universal

	store        *storage.Storage
	ts           *bytes.Buffer
	mixer        *ts.Mixer
	cache        *cache
	resumeOffset uint32
}

// NewStream 初始化TS录制器
func NewStream(info *base.Info, store *storage.Storage) *core.Funnel {
	return core.NewFunnel(NewTerminal(info, store))
}

func NewTerminal(info *base.Info, store *storage.Storage) *Stream {
	buffer := bytes.NewBuffer(nil)

	ret := &Stream{
		Universal: core.NewUniversal(info),
		store:     store,
		ts:        buffer,
		mixer:     ts.NewMixer(buffer),
		cache:     &cache{},
	}

	return ret
}

// Write 处理传入的媒体包并写入 TS 录制片段。
func (s *Stream) Write(p *packet.Packet) error {
	if !s.unpack(p) {
		return nil
	}
	if !s.prepare(false, p.Baseline) {
		return nil
	}

	if s.cache.isKeyframe {
		err := s.store.WriteAt(p.Baseline, s.ts.Bytes(), s.mixer.NextTimestamp())
		if err != nil {
			// 不返回错误，避免存储故障导致实时视频故障
			logging.Error(err)
			return nil
		}

		// 切割TS，从关键帧开始切文件(含序列头)
		if s.store.CanSplit() {
			if !s.prepare(true, p.Baseline) {
				return nil
			}
		} else {
			s.ts.Reset()
		}
	}

	var delta uint32
	if p.Baseline >= s.cache.splitPTS {
		delta = p.Baseline - s.cache.splitPTS
	}
	pktTS := delta + s.resumeOffset
	avcTS := s.cache.composition

	err := s.mixer.Update(p, pktTS, avcTS)
	if err != nil {
		logging.Error(err)
		return nil
	}

	err = s.mixer.Mux(p)
	if err != nil {
		logging.Error(err)
		return nil
	}

	return nil
}

// After 退出后处理流程
func (s *Stream) After() {
	defer s.store.Release()

	err := s.store.Write(s.ts.Bytes(), s.mixer.NextTimestamp())
	if err != nil {
		logging.Error(err)
	}

	// 退出时等待存储收尾，确保关闭错误在释放资源前被记录。
	err = s.store.Close(true)
	if err != nil {
		logging.Error(err)
	}
}

func (s *Stream) Finish() error {
	s.store.ForceCompletion()
	s.After()
	return s.store.Error()
}

// 分离FLV和数据
func (s *Stream) unpack(p *packet.Packet) bool {
	s.cache.isKeyframe = false
	media, err := packet.ClassifyMedia(p)
	if err != nil {
		logging.Errorf("%s,key='%s'", err, s.Info().Key)
		return false
	}
	switch media.Kind {
	case packet.MediaIgnored:
		return false
	case packet.MediaVideo:
		s.cache.isKeyframe = media.Keyframe
		s.cache.composition = uint32(media.CompositionTime)
	case packet.MediaAVCHeader:
		if err := s.mixer.SaveAVCHeader(p); err != nil {
			logging.Error(err)
		}
		return false
	case packet.MediaAACHeader:
		if err := s.mixer.SaveAACHeader(p); err != nil {
			logging.Error(err)
		}
		return false
	}
	return true
}

// 打开文件并且初始化TS头
func (s *Stream) prepare(canSplit bool, baseline uint32) bool {
	if s.store.IsOpened() {
		if !canSplit {
			return true
		}

		// 此处block=false有利于快速生成新的分片，但如果此时进程退出将可能导致有部分碎片未能及时写入存储，因此可能会有数据丢失
		err := s.store.Close(false)
		if err != nil {
			logging.Error(err)
			return false
		}
	}

	if !s.cache.isKeyframe {
		return false
	}

	s.ts.Reset()

	err := s.store.Open()
	if err != nil {
		if !s.store.WaitingFinalization() {
			logging.Error(err)
		}
		return false
	}

	cfg := config.Get().Metadata

	obj := amf.Object{
		"Provider": cfg.Provider,
		"Service":  cfg.Service,
	}

	err = s.mixer.SaveMetadata(obj)
	if err != nil {
		logging.Error(err)
	}

	s.resumeOffset, err = s.store.Resume(s.mixer.Resume, s.mixer.ResumeAt)
	if err != nil {
		logging.Error(err)
		return false
	}

	s.cache.splitPTS = baseline
	s.store.UpdateTime(baseline)
	return true
}

// Name writer's name
func (s *Stream) Name() string {
	return "ts"
}
