# Security

The current TCP adapter accepts only loopback endpoints and has no peer authentication. Local processes can connect to its listener. Do not forward its port or use it for sensitive data. Socket timeouts apply to individual I/O operations; a total request deadline and resource admission limits remain necessary before remote deployment.

This project is not ready to host production data. Current journals store commands in plaintext and are subject to filesystem permissions. Use synthetic data while developing. Journal locks coordinate cooperating local processes; shared/network filesystems are not validated. Do not expose future development RPC services to untrusted networks. Report sensitive findings privately through the repository owner's available contact channel; do not attach credentials or private journal files to public issues.
