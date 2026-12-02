# mantleabsk4/742334 (MANTLEABSK4-DEPLOY)
T0=2026-12-02T10:00:00Z freeze=10:15Z cap_aws=30 mantle<=16.
S0 STS; S1 token-generator 12h ABSK; S2 GET /v1/models;
S3 POST /openai/v1/chat/completions (catalog ids, opus/fable <=2 each);
S4 12*12 verify; S5 SS-cred raw bearer + put_user_policy(bedrock-mantle:*).
Artifact mantleabsk4-all; collect next round >=10:20Z.
