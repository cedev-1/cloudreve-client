/** A `cloudreve://` uri as people read it: `My%20Files` is "My Files". */
export function displayRemotePath(uri: string): string {
  try {
    return decodeURIComponent(uri);
  } catch {
    return uri; // a lone "%": not encoded
  }
}
