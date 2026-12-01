package edu.hcmut.spe.mechanism3;

import java.math.BigInteger;

public class Request {
    static final Request STOP = new Request(-1, "");
    private final long requestId;
    private final String payload;
    private volatile BigInteger result;
    private Integer fibonacciIndex;
    private byte[] storageBytes;

    public Request(long requestId, String payload) {
        this.requestId = requestId;
        this.payload = payload;
    }

    public long requestId() { return requestId; }
    public String payload() { return payload; }
    public BigInteger result() { return result; }
    void result(BigInteger value) { result = value; }

    public String operation() {
        if (payload != null && payload.startsWith("[COMPUTE][")) return "COMPUTE";
        if (payload != null && payload.startsWith("[STORAGE][")) return "STORAGE";
        throw new IllegalArgumentException("payload must start with [COMPUTE] or [STORAGE]");
    }

    public int fibonacciIndex() {
        if (fibonacciIndex != null) return fibonacciIndex;
        try {
            return Integer.parseInt(data("COMPUTE"));
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException("COMPUTE payload must contain an integer index", error);
        }
    }

    public byte[] storageBytes() {
        if (storageBytes != null) return storageBytes;
        String value = data("STORAGE").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("STORAGE payload must contain at least one byte");
        String[] tokens = value.split("\\s+");
        byte[] bytes = new byte[tokens.length];
        for (int i = 0; i < tokens.length; i++) {
            String token = tokens[i];
            if (token.length() != 4 || !token.startsWith("0x")
                    || !isHexDigit(token.charAt(2)) || !isHexDigit(token.charAt(3))) {
                throw new IllegalArgumentException("STORAGE payload contains an invalid hexadecimal byte");
            }
            bytes[i] = (byte) Integer.parseInt(token.substring(2), 16);
        }
        return bytes;
    }

    void parsePayload() {
        if (operation().equals("COMPUTE")) fibonacciIndex = fibonacciIndex();
        else storageBytes = storageBytes();
    }

    private String data(String operation) {
        String prefix = "[" + operation + "][";
        if (payload == null || !payload.startsWith(prefix) || !payload.endsWith("]")) {
            throw new IllegalArgumentException("payload must use [" + operation + "][data] format");
        }
        return payload.substring(prefix.length(), payload.length() - 1);
    }

    private static boolean isHexDigit(char value) {
        return value >= '0' && value <= '9' || value >= 'a' && value <= 'f' || value >= 'A' && value <= 'F';
    }
}
