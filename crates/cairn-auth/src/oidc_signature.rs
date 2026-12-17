//! JOSE asymmetric primitives used by the console's OIDC ID-token verifier.

use aws_lc_rs::signature::{
    self, EcdsaVerificationAlgorithm, RsaParameters, RsaPublicKeyComponents, UnparsedPublicKey,
};

/// Algorithms allowed for OIDC ID tokens; no symmetric or unsigned mode exists.
#[derive(Debug, Clone, Copy)]
pub enum OidcAlgorithm {
    /// RSASSA-PKCS1-v1_5 with SHA-256.
    Rs256,
    /// RSASSA-PKCS1-v1_5 with SHA-384.
    Rs384,
    /// RSASSA-PKCS1-v1_5 with SHA-512.
    Rs512,
    /// RSASSA-PSS with SHA-256.
    Ps256,
    /// RSASSA-PSS with SHA-384.
    Ps384,
    /// RSASSA-PSS with SHA-512.
    Ps512,
    /// ECDSA on P-256 with SHA-256.
    Es256,
    /// ECDSA on P-384 with SHA-384.
    Es384,
    /// ECDSA on P-521 with SHA-512.
    Es512,
}

impl OidcAlgorithm {
    /// Match a supported, case-sensitive JOSE algorithm identifier.
    pub fn from_jose(name: &str) -> Option<Self> {
        Some(match name {
            "RS256" => Self::Rs256,
            "RS384" => Self::Rs384,
            "RS512" => Self::Rs512,
            "PS256" => Self::Ps256,
            "PS384" => Self::Ps384,
            "PS512" => Self::Ps512,
            "ES256" => Self::Es256,
            "ES384" => Self::Es384,
            "ES512" => Self::Es512,
            _ => return None,
        })
    }

    fn rsa(self) -> Option<&'static RsaParameters> {
        Some(match self {
            Self::Rs256 => &signature::RSA_PKCS1_2048_8192_SHA256,
            Self::Rs384 => &signature::RSA_PKCS1_2048_8192_SHA384,
            Self::Rs512 => &signature::RSA_PKCS1_2048_8192_SHA512,
            Self::Ps256 => &signature::RSA_PSS_2048_8192_SHA256,
            Self::Ps384 => &signature::RSA_PSS_2048_8192_SHA384,
            Self::Ps512 => &signature::RSA_PSS_2048_8192_SHA512,
            Self::Es256 | Self::Es384 | Self::Es512 => return None,
        })
    }

    fn ecdsa(self) -> Option<(&'static str, usize, &'static EcdsaVerificationAlgorithm)> {
        Some(match self {
            Self::Es256 => ("P-256", 32, &signature::ECDSA_P256_SHA256_FIXED),
            Self::Es384 => ("P-384", 48, &signature::ECDSA_P384_SHA384_FIXED),
            Self::Es512 => ("P-521", 66, &signature::ECDSA_P521_SHA512_FIXED),
            _ => return None,
        })
    }

    /// Whether this algorithm admits RSA keys.
    pub fn is_rsa(self) -> bool {
        self.rsa().is_some()
    }

    /// The exact named curve and coordinate length for an EC key.
    pub fn ec_curve(self) -> Option<(&'static str, usize)> {
        self.ecdsa().map(|(curve, size, _)| (curve, size))
    }

    /// Verify using a JWK RSA modulus and exponent after checking the algorithm family.
    pub fn verify_rsa(
        self,
        modulus: &[u8],
        exponent: &[u8],
        message: &[u8],
        signature: &[u8],
    ) -> bool {
        self.rsa().is_some_and(|params| {
            RsaPublicKeyComponents {
                n: modulus,
                e: exponent,
            }
            .verify(params, message, signature)
            .is_ok()
        })
    }

    /// Verify a fixed-width JOSE EC signature with an uncompressed SEC1 public key.
    pub fn verify_ec(self, public_key: &[u8], message: &[u8], signature: &[u8]) -> bool {
        self.ecdsa().is_some_and(|(_, size, algorithm)| {
            public_key.len() == 1 + 2 * size
                && signature.len() == 2 * size
                && UnparsedPublicKey::new(algorithm, public_key)
                    .verify(message, signature)
                    .is_ok()
        })
    }
}

/// Fill a 32-byte OIDC nonce, verifier, or session token with system entropy.
pub fn oidc_random_bytes() -> Option<[u8; 32]> {
    let mut bytes = [0; 32];
    aws_lc_rs::rand::fill(&mut bytes).ok()?;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{EcdsaKeyPair, KeyPair};

    #[test]
    fn oidc_elliptic_curve_algorithms_verify_fixed_width_signatures() {
        let random = SystemRandom::new();
        for (algorithm, signer) in [
            (
                OidcAlgorithm::Es256,
                &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            ),
            (
                OidcAlgorithm::Es384,
                &signature::ECDSA_P384_SHA384_FIXED_SIGNING,
            ),
            (
                OidcAlgorithm::Es512,
                &signature::ECDSA_P521_SHA512_FIXED_SIGNING,
            ),
        ] {
            let encoded = EcdsaKeyPair::generate_pkcs8(signer, &random).unwrap();
            let key = EcdsaKeyPair::from_pkcs8(signer, encoded.as_ref()).unwrap();
            let message = b"verified signing input";
            let signed = key.sign(&random, message).unwrap();
            let public = key.public_key().as_ref();
            assert!(algorithm.verify_ec(public, message, signed.as_ref()));
            assert!(!algorithm.verify_ec(public, b"tampered", signed.as_ref()));
            assert!(!OidcAlgorithm::Rs256.verify_ec(public, message, signed.as_ref()));
        }
        for rejected in ["none", "HS256", "hs256", "rs256"] {
            assert!(OidcAlgorithm::from_jose(rejected).is_none());
        }
    }
}
