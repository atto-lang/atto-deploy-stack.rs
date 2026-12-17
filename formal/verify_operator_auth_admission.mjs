// Run: node formal/verify_operator_auth_admission.mjs
function verifyAuthorizationAdmission() {
  // Abstract one expected credential, wrong credentials, malformed and non-UTF8 fields.
  // This is a bounded policy model, not an HTTP parser or Rust implementation proof.
  const token = "Bearer expected";
  const alphabet = [token, "Bearer wrong", "Basic expected", "", null, "Bearer expected, Bearer wrong"];
  const admits = fields => fields.length === 1 && fields[0] === token;
  const firstWins = fields => fields[0] === token;
  const lastWins = fields => fields[fields.length - 1] === token;
  let cases = 0, accepted = 0, firstViolations = 0, lastViolations = 0;
  function explore(fields, remaining) {
    cases++;
    const expected = fields.length === 1 && fields.every(field => field === token);
    if (admits(fields) !== expected) throw Error("admission mismatch");
    if (admits(fields)) accepted++;
    if (firstWins(fields) && !expected) firstViolations++;
    if (lastWins(fields) && !expected) lastViolations++;
    if (remaining > 0) for (const field of alphabet) explore([...fields, field], remaining - 1);
  }
  explore([], 5);
  if (cases !== 9331 || accepted !== 1 || firstViolations === 0 || lastViolations === 0) throw Error("coverage or negative control failure");
  return {cases,accepted,rejected:cases-accepted,firstViolations,lastViolations};
}
console.log(JSON.stringify(verifyAuthorizationAdmission()));
