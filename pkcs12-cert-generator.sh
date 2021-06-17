export AWS_DEFAULT_REGION=us-west-2

rm -f acm_cert.pem acm_cert_pvt_key.pem cert.p12

aws secretsmanager get-secret-value --secret-id /vantage-streams/private-certificate | jq -r '.SecretString' | sed 's/\\n/\n/g' | sed -e :a -e '/./,$!d;/^\n*$/{$d;N;};/\n$/ba'>> acm_cert.pem

aws secretsmanager get-secret-value --secret-id /vantage-streams/private-certificate-key | jq -r '.SecretString' | sed 's/\\n/\n/g' | sed -e :a -e '/./,$!d;/^\n*$/{$d;N;};/\n$/ba'>> acm_cert_pvt_key.pem

export CERT_PASSWORD=$(aws secretsmanager get-secret-value --secret-id /vantage-streams/keystore-password | jq -r '.SecretString')

openssl pkcs12 -export -out cert.p12 -in acm_cert.pem -inkey  acm_cert_pvt_key.pem -passout pass:$CERT_PASSWORD -passin pass:$CERT_PASSWORD

echo $CERT_PASSWORD

mv cert.p12 streams-site-coordinator-service

rm -f acm_cert.pem acm_cert_pvt_key.pem
