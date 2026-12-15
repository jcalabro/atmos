//go:build amd64

package space

//go:noescape
func ltHashAdd2048(dst, src *[LtHashStateSize]byte)

//go:noescape
func ltHashSub2048(dst, src *[LtHashStateSize]byte)
