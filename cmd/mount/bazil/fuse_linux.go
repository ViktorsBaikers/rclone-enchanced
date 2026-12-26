package fuse

const (
	// Maximum file write size we are prepared to receive from the kernel, which
	// sends that much only with InitMaxPages (Linux 4.20).
	maxWrite = 1024 * 1024

	// Maximum size of a request without InitMaxPages with 4kB pages
	// (FUSE_MAX_PAGES_PER_REQ=32), and of a read of the default readahead.
	maxWithoutMaxPages = 128 * 1024
)
