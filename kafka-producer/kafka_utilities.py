import ssl
import os

from kafka import KafkaProducer

from kafka.sasl.oauth import AbstractTokenProvider
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

DEFAULT_REGION = 'us-east-1'

BOOTSTRAP_SERVERS = ['b-2-public.sandboxdbxstreaming.6zth2t.c18.kafka.us-east-1.amazonaws.com:9198',
                     'b-1-public.sandboxdbxstreaming.6zth2t.c18.kafka.us-east-1.amazonaws.com:9198']


class MSKTokenProvider(AbstractTokenProvider):
    def __init__(self, **configs):
        self.region = DEFAULT_REGION
        super().__init__(**configs)

    def update_region(self, region):
        self.region = region

    def token(self):
        token, _ = MSKAuthTokenProvider.generate_auth_token(self.region, aws_debug_creds = True)
        return token


def get_ssl_context():
    context = ssl.create_default_context()
    # context.options &= ssl.OP_NO_TLSv1
    # context.options &= ssl.OP_NO_TLSv1_1
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


def get_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        security_protocol='SASL_SSL',
        sasl_mechanism='OAUTHBEARER',
        sasl_oauth_token_provider=MSKTokenProvider(),
        ssl_context=get_ssl_context(),
    )
