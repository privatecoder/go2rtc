# livehls test fixtures

Generated with ffmpeg (20 frames, 20 fps, 322x242, closed GOP of 10 → 2 GOPs, no B-frames,
parameter sets repeated before every keyframe). The odd size forces a conformance window
(HEVC coded 328x248) resp. cropping (H.264 coded 336x256).

```sh
src="testsrc2=size=322x242:rate=20,format=yuv420p"

# HEVC Main 8-bit
ffmpeg -y -f lavfi -i "$src" -frames:v 20 -c:v libx265 \
  -x265-params keyint=10:min-keyint=10:no-open-gop=1:bframes=0:repeat-headers=1:log-level=error \
  -f hevc hevc_main.h265

# HEVC Main 10
ffmpeg -y -f lavfi -i "testsrc2=size=322x242:rate=20,format=yuv420p10le" -frames:v 20 \
  -c:v libx265 -pix_fmt yuv420p10le \
  -x265-params keyint=10:min-keyint=10:no-open-gop=1:bframes=0:repeat-headers=1:log-level=error \
  -f hevc hevc_main10.h265

# H.264 High
ffmpeg -y -f lavfi -i "$src" -frames:v 20 -c:v libx264 -bf 0 -g 10 -sc_threshold 0 \
  -x264-params repeat-headers=1 -f h264 h264_high.h264

# multi-slice pictures (HEVC 2 slices, H.264 3 slices)
ffmpeg -y -f lavfi -i "$src" -frames:v 20 -c:v libx265 \
  -x265-params keyint=10:min-keyint=10:no-open-gop=1:bframes=0:repeat-headers=1:slices=2:frame-threads=1:log-level=error \
  -f hevc hevc_slices.h265
ffmpeg -y -f lavfi -i "$src" -frames:v 20 -c:v libx264 -bf 0 -g 10 -sc_threshold 0 \
  -x264-params repeat-headers=1:slices=3:threads=1 -f h264 h264_slices.h264
```

`ffprobe -show_streams` reference values (asserted in `TestParseSPS`):

| file | profile | level | width x height | coded | pix_fmt |
|---|---|---|---|---|---|
| hevc_main.h265 | Main | 60 | 322x242 | 328x248 | yuv420p |
| hevc_main10.h265 | Main 10 | 60 | 322x242 | 328x248 | yuv420p10le |
| hevc_slices.h265 | Main | 60 | 322x242 | 328x248 | yuv420p |
| h264_slices.h264 | High | 13 | 322x242 | 322x242 | yuv420p |
| h264_high.h264 | High | 13 | 322x242 | 322x242 | yuv420p |
