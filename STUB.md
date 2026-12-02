# mantleabsk5/742789 (MANTLEABSK5-DEPLOY)
Fix(a) token_gen signature-probe + i739816 proven form + inline SigV4;
fix(b) mint matches bare 'LimitExceeded' -> list+reset(fresh secret).
S0 STS; S1 token-generator 12h ABSK; S2 GET /v1/models;
S3 POST /openai/v1/chat/completions (catalog ids, opus/fable <=2 each);
S4 12*12 verify; S5 SS-cred raw bearer + put_user_policy(bedrock-mantle:*).
Artifact mantleabsk5-all; collect next round >=T0+20min.
