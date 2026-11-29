package core

import (
	"errors"
	"fmt"

	"github.com/nextpkg/goav/amf"
	"github.com/nextpkg/streamd/internal/logging"
)

// 客户端向服务器发送 publish 命令用来发布带有名字的流。
// 任何客户端都可以使用这个 名字播放这个流和接收发布的音频，视频和数据信息
// 格式: <命令名称: publish>,<事务ID: 0>,<命令对象: nil>,<发布流名称>,<发布流类型>
func (s *ConnServer) handlePublish(args []interface{}) error {

	for k, v := range args {
		switch v := v.(type) {
		case float64:
			s.transactionID = uint32(v)
		case amf.Object:
		case string:
			switch k {
			case 2:

				// 发布流的名称
				s.publish.Name = v
				logging.Trace("publish name is ", s.publish.Name)
			case 3:
				// 保存客户端声明的发布类型；录制行为由应用的 recorder 配置控制。
				switch v {
				case publishLive, publishRecord, publishAppend:
					s.publish.Type = v
				default:
					return errors.New("invalid publish type")
				}
			}
		}
	}

	return nil
}

// 客户端发送个命令给服务器用以播放一个流。
// 格式: <命令名称: play>,<事务ID: 0>,<命令对象: nil>,<流名称: string>,<起始时间: number>,<可选回放时间段: number>
func (s *ConnServer) handlePlay(args []interface{}) error {

	for k, v := range args {
		switch v := v.(type) {
		case float64:
			switch k {
			case 0:
				// 事务的 ID 设置为 0
				s.transactionID = uint32(v)
			case 3:
				// start: 一个可选的参数,它指定了起始的时间以秒为单位
				start := int(v)

				switch {
				case start <= -2:
					// 当前仅记录该 start 值，不执行直播转录播查找。
					logging.Tracef("unrealized start=%d", start)
				case start == -1, start == 0:
					// 使用直播播放路径。
				case start > 0:
					// 当前仅记录该 start 值，不执行录播定位。
					logging.Tracef("unrealized start=%d", start)
				}
			case 4:
				// duration: 一个可选的参数，它指定了回放的持续时间以秒为单位
				duration := int(v)

				switch {
				case duration <= -1:
					// 不设置播放时长限制。
				case duration == 0:
					// 当前仅记录零时长请求，不执行单帧播放。
					logging.Tracef("unrealized duration=%d", duration)
				case duration > 0:
					// 当前仅记录指定时长，不按 duration 截断播放。
					logging.Tracef("unrealized duration=%d", duration)
				}
			}
		case amf.Object:
		case string:
			// 需要播放的流的名字
			s.publish.Name = v
		case bool:
			// 一个可选的布尔值或布尔数字，指定示是否刷新之前的播放列表
			logging.Tracef("unrealized play:reset")
		}
	}

	return nil
}

// 获取指定视频的长度
// 格式: <命令名称: getStreamLength>,<事务ID: number>,<发布流名称>
func (s *ConnServer) handleGetStreamLength(args []interface{}) error {

	for _, v := range args {
		switch v := v.(type) {
		case float64:
			s.transactionID = uint32(v)
		case string:

			// 当前 getStreamLength 固定返回零。
			s.duration = 0
		}
	}

	return nil
}

// 客户端发送这个命令去创建一个用于消息通信的逻辑通道
// 音频、视频和metadata都是通过使用 createStream 命令创建的流通道进行传输的
// 格式: <命令名称: createStream>,<事务ID: number>,<命令对象: object>
func (s *ConnServer) handleCreateStream(args []interface{}) error {

	for _, v := range args {
		switch v := v.(type) {
		case float64:
			s.transactionID = uint32(v)
		case amf.Object:

			// 客户端自定义命令对象，当前仅记录日志。
			logging.Trace("unrealized object")
		}
	}

	return nil
}

func (s *ConnServer) connectCommandMsg(v interface{}) error {

	property, ok := v.(amf.Object)
	if !ok {
		return errors.New("invalid connect command object")
	}

	// 客户端连接到服务器上的应用实例名称
	if app, ok := property["app"]; ok {
		str, ok := app.(string)
		if !ok {
			return errors.New("invalid connect app property")
		}
		s.connect.App = str
	}

	// Flash 播放器版本
	if flashVer, ok := property["flashVer"]; ok {
		str, ok := flashVer.(string)
		if !ok {
			return errors.New("invalid connect flashVer property")
		}
		s.connect.FlashVer = str
	}

	// 当前连接的 SWF 源文件地址
	if swfURL, ok := property["swfUrl"]; ok {
		str, ok := swfURL.(string)
		if !ok {
			return errors.New("invalid connect swfUrl property")
		}
		s.connect.SwfURL = str
	}

	// 服务端的地址
	if tcURL, ok := property["tcUrl"]; ok {
		str, ok := tcURL.(string)
		if !ok {
			return errors.New("invalid connect tcUrl property")
		}
		s.connect.TcURL = str
	}

	// 如果使用代理设置为 True
	if fpad, ok := property["fpad"]; ok {
		val, ok := fpad.(bool)
		if !ok {
			return errors.New("invalid connect fpad property")
		}
		s.connect.FPad = val
	}

	// 表明客户端支持的音频编码
	if audioCodecs, ok := property["audioCodecs"]; ok {
		val, ok := audioCodecs.(float64)
		if !ok {
			return errors.New("invalid connect audioCodecs property")
		}
		s.connect.AudioCodecs = int(val)
	}

	// 表明客户端支持的视频频编码
	if videoCodecs, ok := property["videoCodecs"]; ok {
		val, ok := videoCodecs.(float64)
		if !ok {
			return errors.New("invalid connect videoCodecs property")
		}
		s.connect.VideoCodecs = int(val)
	}

	// 表明支持的特殊的视频函数
	if videoFunction, ok := property["videoFunction"]; ok {
		val, ok := videoFunction.(float64)
		if !ok {
			return errors.New("invalid connect videoFunction property")
		}
		s.connect.VideoFunction = int(val)
	}

	// 加载 SWF 文件的网页地址
	if pageURL, ok := property["pageUrl"]; ok {
		str, ok := pageURL.(string)
		if !ok {
			return errors.New("invalid connect pageUrl property")
		}
		s.connect.PageURL = str
	}

	// AMF 编码方法
	if objectEncoding, ok := property["objectEncoding"]; ok {
		val, ok := objectEncoding.(float64)
		if !ok {
			return errors.New("invalid connect objectEncoding property")
		}
		s.connect.ObjectEncoding = int(val)
	}

	return nil
}

// 解析客户端发过来的connect指令
// 客户端发送连接命令给服务器去请求连接服务器上的一个应用实例
// 消息格式: <命令名称: connect>,<事务ID: number>,<命令对象: object>,<可选用户参数: object>
func (s *ConnServer) handleConnect(args []interface{}) error {

	for k, v := range args {
		switch v := v.(type) {
		case float64:

			// 事务ID
			id := int(v)
			if id != 1 {
				return fmt.Errorf("invalid transaction ID=%d", id)
			}

			s.transactionID = 1
		case amf.Object:

			// 命令对象
			if k == 1 {

				if err := s.connectCommandMsg(v); err != nil {
					return err
				}
				continue
			}

			// 用户可选参数，当前仅记录日志。
			logging.Tracef("unrealized optional user object")
		}
	}

	return nil
}

// 解析客户端发过来的fcUnpublish指令
// 消息格式: <命令名称: FCUnpublish>,<事务ID: number>,<命令对象: nil>,<流名称: string>
func (s *ConnServer) handleFcunpublish(args []interface{}) error {

	for _, v := range args {
		switch v := v.(type) {
		case float64:
			s.transactionID = uint32(v)
		case amf.Object:
		case string:
			publishName := v
			if publishName != s.publish.Name {
				return fmt.Errorf("invalid publish name=%s", publishName)
			}
		}
	}

	return nil
}

// 解析客户端发过来的deleteStream指令，不需要响应客户端
// 格式：<命令名称: deleteStream>,<事务ID: 0>,<命令对象: nil>,<流ID: number>
func (s *ConnServer) handleDeleteStream(args []interface{}) error {

	for k, v := range args {
		switch v := v.(type) {
		case float64:
			num := uint32(v)

			switch k {
			case 0:
				// 事务ID
				transactionID := num
				if transactionID != 0 {
					return errors.New("invalid request data")
				}
			case 2:
				// 流ID
				streamID := num
				if streamID != s.streamID {
					return errors.New("invalid stream ID")
				}
			}
		case amf.Object:
		}
	}

	return nil
}
