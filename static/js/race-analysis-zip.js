const encoder = new TextEncoder();
const crcTable = Uint32Array.from({ length: 256 }, (_, value) => {
  for (let bit = 0; bit < 8; bit++) value = value & 1 ? 0xedb88320 ^ value >>> 1 : value >>> 1;
  return value >>> 0;
});
export function crc32(bytes) {
  let crc = 0xffffffff;
  for (const byte of bytes) crc = crcTable[(crc ^ byte) & 0xff] ^ crc >>> 8;
  return (crc ^ 0xffffffff) >>> 0;
}

// PNGs are already compressed. Stored ZIP entries avoid a compression dependency.
export async function raceZip(files) {
  if (!files.length || files.length > 65535) throw new Error('Le ZIP doit contenir entre 1 et 65 535 fichiers.');
  const chunks = [], directory = [], names = new Set();
  let offset = 0, directorySize = 0;
  for (const { name, blob } of files) {
    if (typeof name !== 'string' || !name || /[/\\\0]/.test(name) || names.has(name)) throw new Error('Nom de fichier ZIP invalide ou dupliqué.');
    names.add(name);
    const filename = encoder.encode(name);
    if (filename.length > 65535 || blob.size > 0xffffffff || offset + blob.size + filename.length + 30 > 0xffffffff) throw new Error('Archive trop volumineuse pour le format ZIP pris en charge.');
    const crc = crc32(new Uint8Array(await blob.arrayBuffer()));
    const local = new Uint8Array(30 + filename.length), l = new DataView(local.buffer);
    l.setUint32(0, 0x04034b50, true); l.setUint16(4, 20, true); l.setUint16(6, 0x0800, true);
    l.setUint16(12, 0x21, true);
    l.setUint32(14, crc, true); l.setUint32(18, blob.size, true); l.setUint32(22, blob.size, true);
    l.setUint16(26, filename.length, true); local.set(filename, 30);
    chunks.push(local, blob);
    const central = new Uint8Array(46 + filename.length), c = new DataView(central.buffer);
    c.setUint32(0, 0x02014b50, true); c.setUint16(4, 20, true); c.setUint16(6, 20, true);
    c.setUint16(8, 0x0800, true); c.setUint16(14, 0x21, true);
    c.setUint32(16, crc, true); c.setUint32(20, blob.size, true); c.setUint32(24, blob.size, true);
    c.setUint16(28, filename.length, true); c.setUint32(42, offset, true); central.set(filename, 46);
    directory.push(central);
    directorySize += central.length;
    offset += local.length + blob.size;
  }
  if (offset + directorySize + 22 > 0xffffffff) throw new Error('Archive trop volumineuse pour le format ZIP pris en charge.');
  const end = new DataView(new ArrayBuffer(22));
  end.setUint32(0, 0x06054b50, true); end.setUint16(8, files.length, true); end.setUint16(10, files.length, true);
  end.setUint32(12, directorySize, true); end.setUint32(16, offset, true);
  return new Blob([...chunks, ...directory, end.buffer], { type: 'application/zip' });
}
