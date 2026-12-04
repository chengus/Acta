//! File-system identity captured from the same handle used for discovery or decoding.
//! In-place changes are checked separately against stored frame fingerprints.
//! Unix uses device/inode; Windows uses volume/index from its stable Win32 API
//! because the corresponding Rust metadata methods are unavailable on our MSRV.
//! Other targets retain the weaker length/mtime fallback.

use std::io;
use std::path::Path;

use crate::error::{Error, ErrorContext, Result};

/// Identity of the file at a path at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileIdentity {
    #[cfg(unix)]
    Unix { device: u64, inode: u64 },
    #[cfg(windows)]
    Windows { volume: u32, index: u64 },
    #[cfg(not(any(unix, windows)))]
    Other { length: u64, modified: Option<u64> },
}

impl FileIdentity {
    /// Capture identity from the live handle used to read the file.
    pub(crate) fn capture(file: &std::fs::File) -> io::Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            let metadata = file.metadata()?;
            Ok(Self::Unix {
                device: metadata.dev(),
                inode: metadata.ino(),
            })
        }
        #[cfg(windows)]
        {
            Self::from_handle(file)
        }
        #[cfg(not(any(unix, windows)))]
        {
            use std::time::SystemTime;

            let metadata = file.metadata()?;
            Ok(Self::Other {
                length: metadata.len(),
                modified: metadata
                    .modified()
                    .ok()
                    .and_then(|time| time.duration_since(SystemTime::UNIX_EPOCH).ok())
                    .map(|duration| duration.as_secs()),
            })
        }
    }

    /// Refuse this open handle if it differs from the captured identity.
    ///
    /// A mismatch is reported as [`ErrorKind::FileReplaced`](crate::ErrorKind)
    /// with a context naming the path, so a caller can distinguish a replaced
    /// path from corruption of the file it holds. A path that no longer
    /// exists is an ordinary I/O error instead, which keeps the two failure
    /// shapes easy to tell apart.
    pub(crate) fn expect_unchanged(self, file: &std::fs::File, path: &Path) -> Result<()> {
        let current = FileIdentity::capture(file)
            .map_err(|error| Error::io(error, None).with_context(ErrorContext::File))?;
        if current == self {
            return Ok(());
        }
        Err(replaced(path))
    }

    #[cfg(windows)]
    fn from_handle(file: &std::fs::File) -> io::Result<Self> {
        use std::ffi::c_void;
        use std::mem::zeroed;
        use std::os::windows::io::AsRawHandle;

        #[repr(C)]
        struct FileTime {
            low: u32,
            high: u32,
        }

        #[repr(C)]
        struct ByHandleFileInformation {
            file_attributes: u32,
            creation_time: FileTime,
            last_access_time: FileTime,
            last_write_time: FileTime,
            volume_serial_number: u32,
            file_size_high: u32,
            file_size_low: u32,
            number_of_links: u32,
            file_index_high: u32,
            file_index_low: u32,
        }

        // `BY_HANDLE_FILE_INFORMATION` is ten 32-bit fields; a mismatch here
        // would mean the declaration below no longer describes what the OS
        // writes, which is worth failing the build over rather than reading.
        const _: () = assert!(size_of::<ByHandleFileInformation>() == 52);

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetFileInformationByHandle(
                file: *mut c_void,
                information: *mut ByHandleFileInformation,
            ) -> i32;
        }

        // SAFETY: `as_raw_handle` returns the live handle owned by `file`, and
        // the call only fills in the caller-owned structure below. Nothing
        // Rust owns outlives the call.
        let mut information: ByHandleFileInformation = unsafe { zeroed() };
        let result = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut information) };
        if result == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self::Windows {
            volume: information.volume_serial_number,
            index: (u64::from(information.file_index_high) << 32)
                | u64::from(information.file_index_low),
        })
    }
}

/// The one shape a refusal to adopt the file at `path` takes.
pub(crate) fn replaced(path: &Path) -> Error {
    Error::file_replaced(format!(
        "the file at {} is not the file this reader opened; it was replaced \
         and this reader refuses to adopt it",
        path.display()
    ))
    .with_context(ErrorContext::File)
}
