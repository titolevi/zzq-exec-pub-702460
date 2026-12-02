# mantleabsk6/744100 (MANTLEABSK6-DEPLOY)
Push Bearer from read-only catalog to real output:
S0 STS; S1 token-generator 12h ABSK; S2 GET /v1/models;
S3 POST /openai/v1/chat/completions x {gpt-6.2-sol, gpt-5.5, deepseek.v3.1};
S4 native matrix 4 paths x 2 models x 2 auth (anthropic-version);
S5 SS-cred reset -> /v1/models + native messages (locate 401 invalid_api_key).
Artifact mantleabsk6-all; collect next round >=T0+20min.
