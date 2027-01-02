// Synthetic issuer and an independent reader of public checkpoint statements.
// No private key is written to stdout, argv or an environment variable.
import assert from 'node:assert/strict';
import { createPublicKey, generateKeyPairSync, verify } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';

const action = process.argv[2];
if (action === 'issue') {
  const keys = [1, 2, 3].map(voter => {
    const { privateKey, publicKey } = generateKeyPairSync('ed25519');
    writeFileSync(`signer-${voter}.key`, privateKey.export({ format: 'der', type: 'pkcs8' }),
      { flag: 'wx', mode: 0o600 });
    const { kty, crv, x } = publicKey.export({ format: 'jwk' });
    assert.equal(kty, 'OKP');
    assert.equal(crv, 'Ed25519');
    return Buffer.from(x, 'base64url').toString('hex');
  });
  console.log(JSON.stringify(keys));
} else if (action === 'verify') {
  const rows = JSON.parse(readFileSync(0, 'utf8'));
  assert.ok(rows.length === 2 || rows.length === 3);
  for (const [publicKey, statement, signature] of rows) {
    const key = createPublicKey({ format: 'jwk', key: {
      kty: 'OKP', crv: 'Ed25519', x: Buffer.from(publicKey, 'hex').toString('base64url')
    } });
    const data = Buffer.from(statement, 'hex'), sig = Buffer.from(signature, 'hex');
    assert.equal(verify(null, data, key, sig), true);
    // A different statement must not verify under the same signature.
    data[0] ^= 1;
    assert.equal(verify(null, data, key, sig), false);
  }
  console.log(rows.length);
} else {
  throw new Error('expected issue or verify');
}
