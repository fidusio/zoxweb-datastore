package io.xlogistx.datastore.h2p.test;

import io.xlogistx.datastore.h2p.H2PDataStore;
import io.xlogistx.datastore.h2p.H2PDataStore.RestoreMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.zoxweb.server.security.CipherCodecs;
import org.zoxweb.server.security.KeyMakerProvider;
import org.zoxweb.server.util.IDGs;
import org.zoxweb.shared.api.APIException;
import org.zoxweb.shared.crypto.EncapsulatedKey;
import org.zoxweb.shared.crypto.EncryptedData;
import org.zoxweb.shared.data.CreditCardInfo;
import org.zoxweb.shared.data.DetailedCreditCardInfo;
import org.zoxweb.shared.data.PropertyImpl;
import org.zoxweb.shared.data.SecureDocument;
import org.zoxweb.shared.data.SetNameDescriptionImpl;
import org.zoxweb.shared.db.QueryMatch;
import org.zoxweb.shared.filters.FilterType;
import org.zoxweb.shared.security.AccessSecurityException;
import org.zoxweb.shared.util.Const.RelationalOperator;
import org.zoxweb.shared.util.NVBlob;
import org.zoxweb.shared.util.NVConfig;
import org.zoxweb.shared.util.NVConfigEntity;
import org.zoxweb.shared.util.NVConfigEntityPortable;
import org.zoxweb.shared.util.NVConfigManager;
import org.zoxweb.shared.util.NVEntity;
import org.zoxweb.shared.util.NVGenericMap;
import org.zoxweb.shared.util.NVPair;
import org.zoxweb.shared.util.SUS;
import org.zoxweb.shared.util.SharedBase64;
import org.zoxweb.shared.util.SharedBase64.Base64Type;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Field encryption at rest (plan Stream A, packed form): ENCRYPT / ENCRYPT_MASK attributes live in a
 * {@code bytea} column holding the record's {@code CipherCodecs} packed bytes when the store
 * encrypts (UTF-8 clear text otherwise), are opened under the owner's key chain, keys live and die
 * with the entity, dumps carry the bytes beside the entity line, and an encrypting store refuses to
 * query encrypted columns by value. Since the store checks every read (2026-10-02) a subject without
 * {@code read} on a row does not get the row at all, so it never sees a mask either; the mask is
 * still what a masked value written back is recognized by.
 */
public class H2PFieldCryptoTest {

    private static final String CARD = "4111111111111111";
    private static final String CARD2 = "4012888888881881";
    private static H2PDataStore ds;

    @BeforeAll
    public static void setup() {
        ds = CryptoTestSupport.newStore("h2p_field_crypto", true, true);
    }

    @AfterEach
    public void reset() {
        TestSecurityController.currentSubject = null;
        TestSecurityController.currentApp = null;
        TestSecurityController.revokeAll();
        KeyMakerProvider.SINGLETON.setMasterSecretKey(CryptoTestSupport.masterKey());
    }

    /**
     * Dual ownership (2026-10-20): a sealed field on a row an app owns hangs off the key of the app's
     * owner subject (its registrar), not the creator's; the creator reads it only through an app
     * right, a share opens it through the app's chain, and the creator's key is not in the chain.
     */
    @Test
    public void appOwnedRow_sealedUnderTheAppOwnerKey_creatorNeedsAppRight_shareOpens() throws Exception {
        String registrar = CryptoTestSupport.newSubjectWithKey(ds);
        org.zoxweb.shared.app.AppIDDefault app = new org.zoxweb.shared.app.AppIDDefault("fc" + Long.toHexString(System.nanoTime()) + ".com", "app");
        app.setSubjectGUID(registrar);
        TestSecurityController.system(() -> ds.insert(app));
        String appGUID = app.getGUID();
        String fqcn = CreditCardInfo.class.getName();

        String creator = login(ds);
        TestSecurityController.currentApp = appGUID;
        TestSecurityController.register(appGUID, CreditCardInfo.class);
        CreditCardInfo c = ds.insert(card(CARD));
        assertEquals(appGUID, c.getAppGUID(), "the app owns the row");
        assertEquals(creator, c.getSubjectGUID());
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, c.getGUID()), "one entity key row");
        EncapsulatedKey key = TestSecurityController.system(() -> KeyMakerProvider.SINGLETON.lookupEncapsulatedKey(ds, c.getGUID()));
        assertEquals(registrar, key.getSubjectGUID(), "the entity key is wrapped under the app owner's key, not the creator's");
        Object raw = CryptoTestSupport.rawColumn(ds, CreditCardInfo.NVC_CREDIT_CARD_INFO.getName(), "card_number", c.getGUID());
        assertTrue(raw instanceof byte[] && !new String((byte[]) raw, StandardCharsets.UTF_8).equals(CARD), "sealed in the column");

        // the creator holds nothing by subject_guid: the row is not there until it holds read on the class in the app
        assertTrue(ds.searchByID(CreditCardInfo.NVC_CREDIT_CARD_INFO, c.getGUID()).isEmpty());
        TestSecurityController.grantApp(appGUID, fqcn, creator, "read");
        assertEquals(CARD, cardById(ds, c.getGUID()).getCardNumber(), "opened through the app's chain");

        // a third subject with a share of the row reads it clear through the app's chain
        String third = login(ds);
        TestSecurityController.currentApp = null;
        TestSecurityController.grant(c.getGUID(), third, "read");
        assertEquals(CARD, cardById(ds, c.getGUID()).getCardNumber(), "a share decrypts through the owner's chain, as today");
        // the registrar itself, in a login without app and without any grant, does not reach the row: owning the key chain is not a right
        TestSecurityController.currentSubject = registrar;
        assertTrue(ds.searchByID(CreditCardInfo.NVC_CREDIT_CARD_INFO, c.getGUID()).isEmpty());

        // the creator's subject key is not in the chain: without it the row still opens
        EncapsulatedKey creatorKey = TestSecurityController.system(() -> KeyMakerProvider.SINGLETON.lookupEncapsulatedKey(ds, creator));
        assertNotNull(creatorKey);
        TestSecurityController.systemRun(() -> ds.delete(creatorKey, false));
        TestSecurityController.currentSubject = third;
        assertEquals(CARD, cardById(ds, c.getGUID()).getCardNumber(), "readable without the creator's key");

        // an editor with update on the class re-seals under the same chain
        String editor = login(ds);
        TestSecurityController.currentApp = appGUID;
        TestSecurityController.grantApp(appGUID, fqcn, editor, "read", "update");
        CreditCardInfo edit = cardById(ds, c.getGUID());
        edit.setCardNumber(CARD2);
        ds.update(edit);
        assertEquals(CARD2, cardById(ds, c.getGUID()).getCardNumber());
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, c.getGUID()), "still one key row");

        // the row and its key go together; the app record is cleaned up
        TestSecurityController.grantApp(appGUID, fqcn, editor, "delete");
        assertTrue(ds.delete(edit, false));
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, c.getGUID()));
        TestSecurityController.systemRun(() -> ds.delete(app, false));
    }

    private static String login(H2PDataStore store) {
        String s = CryptoTestSupport.newSubjectWithKey(store);
        TestSecurityController.currentSubject = s;
        return s;
    }

    private static CreditCardInfo card(String number) {
        CreditCardInfo c = new CreditCardInfo();
        c.setCardNumber(number);
        c.setCardHolderName("Test Owner");
        return c;
    }

    private static <T extends NVEntity> T byId(H2PDataStore store, NVConfigEntity nvce, String guid) {
        List<T> found = store.searchByID(nvce, guid);
        assertFalse(found.isEmpty(), "row " + guid + " exists");
        return found.get(0);
    }

    private static CreditCardInfo cardById(H2PDataStore store, String guid) { return H2PFieldCryptoTest.<CreditCardInfo>byId(store, CreditCardInfo.NVC_CREDIT_CARD_INFO, guid); }
    private static DetailedCreditCardInfo detailedById(H2PDataStore store, String guid) { return H2PFieldCryptoTest.<DetailedCreditCardInfo>byId(store, DetailedCreditCardInfo.NVC_DETAILED_CREDIT_CARD_INFO, guid); }
    private static SecureDocument docById(H2PDataStore store, String guid) { return H2PFieldCryptoTest.<SecureDocument>byId(store, SecureDocument.NVC_SECURE_DOCUMENT, guid); }
    private static PropertyImpl propById(H2PDataStore store, String guid) { return H2PFieldCryptoTest.<PropertyImpl>byId(store, PropertyImpl.NVC_PROPERTY_IMPL, guid); }

    /** The stored bytes of the card_number column. */
    private static byte[] rawCard(H2PDataStore store, String guid) throws Exception {
        Object v = CryptoTestSupport.rawColumn(store, CreditCardInfo.NVC_CREDIT_CARD_INFO.getName(), "card_number", guid);
        assertTrue(v == null || v instanceof byte[], "bytea column, got " + (v != null ? v.getClass() : null));
        return (byte[]) v;
    }

    private static EncryptedData assertPacked(byte[] stored, String... mustNotContain) {
        assertNotNull(stored);
        assertEquals(EncryptedData.VERSION, stored[0] & 0xFF, "packed record starts with the version byte");
        String asText = new String(stored, StandardCharsets.ISO_8859_1);
        for (String s : mustNotContain) assertFalse(asText.contains(s), "no plaintext in the column");
        EncryptedData record = CipherCodecs.EDDecoder.decode(stored);
        assertEquals("A256GCM", record.getAlgorithm());
        assertEquals(String.class.getName(), record.getDataType());
        return record;
    }

    @Test
    public void ownerRoundTrip_columnHoldsPackedRecordNotPlaintext() throws Exception {
        String owner = login(ds);
        CreditCardInfo c = ds.insert(card(CARD));
        assertEquals(owner, c.getSubjectGUID(), "associated with the bound subject");
        assertEquals(CARD, c.getCardNumber(), "the caller's object keeps its plaintext");

        EncryptedData record = assertPacked(rawCard(ds, c.getGUID()), CARD);
        assertEquals("****1111", record.getMask(), "mask authenticated in the record");

        assertEquals(CARD, cardById(ds, c.getGUID()).getCardNumber(), "owner reads the clear value");
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, c.getGUID()), "exactly one entity key row");
    }

    @Test
    public void nonOwner_rowAbsent_grantReadsClear_nobodyBoundSeesNothing() throws Exception {
        login(ds);
        CreditCardInfo masked = ds.insert(card(CARD));
        DetailedCreditCardInfo plain = new DetailedCreditCardInfo();
        plain.setCardNumber(CARD);
        plain.setCardHolderName("Test Owner");
        plain = ds.insert(plain);
        final String plainGUID = plain.getGUID();

        String stranger = login(ds);
        assertTrue(ds.searchByID(CreditCardInfo.NVC_CREDIT_CARD_INFO, masked.getGUID()).isEmpty(), "no read permission: the row is not returned");
        assertTrue(ds.searchByID(DetailedCreditCardInfo.NVC_DETAILED_CREDIT_CARD_INFO, plainGUID).isEmpty());

        // a share (resource:<guid>:<stranger>:read) returns the row and opens it under the OWNER's key chain
        TestSecurityController.grant(masked.getGUID(), stranger, "read");
        TestSecurityController.grant(plainGUID, stranger, "read");
        assertEquals(CARD, cardById(ds, masked.getGUID()).getCardNumber());
        DetailedCreditCardInfo p = detailedById(ds, plainGUID);
        assertEquals(CARD, p.getCardNumber());
        assertEquals("Test Owner", p.getCardHolderName());

        // nobody bound: nothing, never an exception
        TestSecurityController.currentSubject = null;
        assertTrue(ds.searchByID(CreditCardInfo.NVC_CREDIT_CARD_INFO, masked.getGUID()).isEmpty());
        assertTrue(ds.searchByID(DetailedCreditCardInfo.NVC_DETAILED_CREDIT_CARD_INFO, plainGUID).isEmpty());
    }

    @Test
    public void maskWriteBackKeepsSecret_newValueReseals_emptyClears() throws Exception {
        String owner = login(ds);
        CreditCardInfo c = ds.insert(card(CARD));
        byte[] stored = rawCard(ds, c.getGUID());

        // the mask written back (a client that only ever showed ****1111) keeps the stored ciphertext byte for byte
        assertEquals(owner, c.getSubjectGUID());
        CreditCardInfo maskedView = cardById(ds, c.getGUID());
        ((NVPair) maskedView.lookup("card_number")).setValueFilter(FilterType.ENCRYPT_MASK);
        ((NVPair) maskedView.lookup("card_number")).setValue("****1111");
        maskedView.setCardHolderName("Renamed Owner");
        ds.update(maskedView);
        assertArrayEquals(stored, rawCard(ds, c.getGUID()), "stored record kept");
        assertEquals(CARD, cardById(ds, c.getGUID()).getCardNumber());
        assertEquals("Renamed Owner", cardById(ds, c.getGUID()).getCardHolderName());

        // a new value re-seals with a fresh nonce
        CreditCardInfo fresh = cardById(ds, c.getGUID());
        fresh.setCardNumber(CARD2);
        ds.update(fresh);
        byte[] stored2 = rawCard(ds, c.getGUID());
        assertFalse(java.util.Arrays.equals(stored, stored2));
        assertEquals("****1881", assertPacked(stored2, CARD, CARD2).getMask());
        assertEquals(CARD2, cardById(ds, c.getGUID()).getCardNumber());

        // empty clears
        CreditCardInfo clear = cardById(ds, c.getGUID());
        ((NVPair) clear.lookup("card_number")).setValueFilter(FilterType.ENCRYPT_MASK);
        ((NVPair) clear.lookup("card_number")).setValue("");
        ds.update(clear);
        assertNull(rawCard(ds, c.getGUID()));
    }

    @Test
    public void secureDocument_encryptOnly_roundTrip_andPatch() throws Exception {
        login(ds);
        SecureDocument doc = new SecureDocument();
        doc.setName("doc");
        doc.setContent("top secret body");
        doc = ds.insert(doc);
        Object raw = CryptoTestSupport.rawColumn(ds, SecureDocument.NVC_SECURE_DOCUMENT.getName(), "content", doc.getGUID());
        assertPacked((byte[]) raw, "secret");
        assertEquals("top secret body", docById(ds, doc.getGUID()).getContent());

        doc.setContent("patched body");
        ds.patch(doc, true, false, false, true, "content");
        assertEquals("patched body", docById(ds, doc.getGUID()).getContent());
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, doc.getGUID()), "still one key row after update/patch");
    }

    @Test
    public void nonOwnerWrite_deniedByController_updateGrantAllows() {
        login(ds);
        CreditCardInfo c = ds.insert(card(CARD));
        String other = login(ds);
        TestSecurityController.grant(c.getGUID(), other, "read");
        CreditCardInfo view = cardById(ds, c.getGUID());
        view.setCardNumber(CARD2);
        assertThrows(AccessSecurityException.class, () -> ds.update(view), "read is not update");
        TestSecurityController.grant(c.getGUID(), other, "update");
        ds.update(view);
        assertEquals(CARD2, cardById(ds, c.getGUID()).getCardNumber());
    }

    @Test
    public void queryOnEncryptedColumnRejected_nullTestAllowed() {
        login(ds);
        ds.insert(card(CARD));
        assertThrows(IllegalArgumentException.class, () -> ds.search(CreditCardInfo.NVC_CREDIT_CARD_INFO, null,
                new QueryMatch<>(RelationalOperator.EQUAL, CARD, "card_number")));
        List<CreditCardInfo> withCard = ds.search(CreditCardInfo.NVC_CREDIT_CARD_INFO, null,
                new QueryMatch<>(RelationalOperator.NOT_EQUAL, null, "card_number"));
        assertFalse(withCard.isEmpty(), "IS NOT NULL still allowed");
    }

    @Test
    public void missingSubjectKey_missingSubject_missingMasterKey_failLoud() {
        // bound subject without a subject key
        TestSecurityController.currentSubject = CryptoTestSupport.newSubjectGUID();
        AccessSecurityException e = assertThrows(AccessSecurityException.class, () -> ds.insert(card(CARD)));
        assertTrue(e.getMessage().contains("No key"), e.getMessage());

        // nobody bound: no subject_guid -> refused before any statement
        TestSecurityController.currentSubject = null;
        assertThrows(AccessSecurityException.class, () -> ds.insert(card(CARD)));

        // master key unloaded
        login(ds);
        KeyMakerProvider.SINGLETON.setMasterSecretKey((javax.crypto.SecretKey) null);
        assertThrows(AccessSecurityException.class, () -> ds.insert(card(CARD)));
    }

    /** No controller, no key maker or neither: the store refuses to connect, so nothing — sealed or plain — reaches the database. */
    @Test
    public void incompleteConfiguration_databaseRefused() {
        TestSecurityController.currentSubject = CryptoTestSupport.newSubjectGUID();
        PropertyImpl p = new PropertyImpl();
        p.setName("plain");
        for (boolean[] flags : new boolean[][]{{true, false}, {false, true}, {false, false}}) {
            H2PDataStore incomplete = CryptoTestSupport.newStore("h2p_field_crypto_incomplete_" + flags[0] + "_" + flags[1], flags[0], flags[1]);
            assertThrows(AccessSecurityException.class, incomplete::newConnection);
            assertThrows(AccessSecurityException.class, () -> incomplete.insert(card(CARD)));
            assertThrows(AccessSecurityException.class, () -> incomplete.insert(p), "a plain entity is refused too");
            assertThrows(AccessSecurityException.class, () -> incomplete.search(CreditCardInfo.NVC_CREDIT_CARD_INFO, null));
        }
        assertTrue(ds.isEncryptionActive());
    }

    @Test
    public void clearTextRow_readableInActiveStore_deleteRemovesKeys() throws Exception {
        String owner = login(ds);
        CreditCardInfo c = ds.insert(card(CARD));
        // a row written by a non-encrypting store: UTF-8 clear text in the bytea column
        try (Connection con = ds.newConnection();
             PreparedStatement ps = con.prepareStatement("UPDATE \"" + CreditCardInfo.NVC_CREDIT_CARD_INFO.getName() + "\" SET \"card_number\" = ? WHERE \"guid\" = ?")) {
            ps.setBytes(1, CARD2.getBytes(StandardCharsets.UTF_8));
            ps.setObject(2, IDGs.UUIDV7.decode(c.getGUID()));
            ps.executeUpdate();
        }
        assertEquals(CARD2, cardById(ds, c.getGUID()).getCardNumber(), "clear text is handed back as it is");
        assertEquals(owner, cardById(ds, c.getGUID()).getSubjectGUID());

        // delete by entity and by criteria both remove the entity's key row
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, c.getGUID()));
        assertTrue(ds.delete(c, false));
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, c.getGUID()));

        CreditCardInfo c2 = ds.insert(card(CARD));
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, c2.getGUID()));
        assertTrue(ds.delete(CreditCardInfo.NVC_CREDIT_CARD_INFO, new QueryMatch<>(RelationalOperator.EQUAL, c2.getGUID(), "guid")));
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, c2.getGUID()));
    }

    @Test
    public void schemalessPair_encryptMask_inProperties() throws Exception {
        login(ds);
        String secret = "s3cr3t-value-12345678";
        PropertyImpl p = new PropertyImpl();
        p.setName("with-secret");
        p.getProperties().build(new NVPair("api_secret", secret, FilterType.ENCRYPT_MASK));
        p.getProperties().build(new NVPair("plain", "visible"));
        p = ds.insert(p);
        assertEquals(secret, p.getProperties().getValue("api_secret"), "caller's object untouched");

        Object raw = CryptoTestSupport.rawColumn(ds, PropertyImpl.NVC_PROPERTY_IMPL.getName(), "properties", p.getGUID());
        String json = raw instanceof org.postgresql.util.PGobject ? ((org.postgresql.util.PGobject) raw).getValue() : raw.toString();
        assertFalse(json.contains("s3cr3t"), json);
        assertFalse(json.contains("A256GCM"), "no canonical text anywhere: " + json);
        assertTrue(json.contains("visible"));
        // the pair carries base64url of the packed record
        NVGenericMap storedProps = org.zoxweb.server.util.GSONUtil.fromJSONDefault(json, NVGenericMap.class);
        String carrier = storedProps.getValue("api_secret");
        EncryptedData record = CipherCodecs.EDDecoder.decode(SharedBase64.decode(Base64Type.URL, carrier));
        assertEquals("****5678", record.getMask());

        PropertyImpl back = propById(ds, p.getGUID());
        assertEquals(secret, back.getProperties().getValue("api_secret"));
        assertEquals("visible", back.getProperties().getValue("plain"));

        TestSecurityController.currentSubject = CryptoTestSupport.newSubjectWithKey(ds);
        assertTrue(ds.searchByID(PropertyImpl.NVC_PROPERTY_IMPL, p.getGUID()).isEmpty(), "no read permission: no row, so no pair either");
    }

    @Test
    public void dumpCarriesBytesBesideEntity_restoreReadableUnderSameMasterKey() throws Exception {
        String owner = login(ds);
        CreditCardInfo c = ds.insert(card(CARD));
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        // a dump moves every row: refused for a logged-in subject, it runs in the system context only
        assertThrows(AccessSecurityException.class, () -> ds.dump(new ByteArrayOutputStream(), false, CreditCardInfo.NVC_CREDIT_CARD_INFO));
        TestSecurityController.system(() -> ds.dump(bos, false, CreditCardInfo.NVC_CREDIT_CARD_INFO, EncapsulatedKey.NVCE_ENCAPSULATED_KEY));
        String dump = bos.toString(StandardCharsets.UTF_8);
        assertFalse(dump.contains(CARD), "dump carries the record bytes, never the plaintext");
        // the EncapsulatedKey entities legitimately carry alg=A256GCM as a field; the |-joined canonical
        // text form of a record must not appear anywhere
        assertFalse(dump.contains("|A256GCM|"), "no canonical text form in the dump");
        assertFalse(dump.contains("\"card_number\":\"2|"), "no canonical text in the entity line");
        assertTrue(dump.contains("\"enc\":{\"card_number\":\""), "encrypted column rides beside the entity line");

        H2PDataStore target = CryptoTestSupport.newStore("h2p_field_crypto_restore_" + UUID.randomUUID().toString().replace("-", ""), true, true);
        assertThrows(AccessSecurityException.class, () -> target.restore(new ByteArrayInputStream(bos.toByteArray()), RestoreMode.MERGE));
        NVGenericMap stats = TestSecurityController.system(() -> target.restore(new ByteArrayInputStream(bos.toByteArray()), RestoreMode.MERGE));
        assertNotNull(stats);
        // same master key + the key rows travelled with the dump: the owner reads the clear value
        TestSecurityController.currentSubject = owner;
        assertEquals(CARD, cardById(target, c.getGUID()).getCardNumber());
        assertArrayEquals(rawCard(ds, c.getGUID()), rawCard(target, c.getGUID()), "restore writes the bytes verbatim");
    }

    // ------------------------------------------------------------------ ENCRYPT on a byte[] attribute (2026-12-02)

    /** A test type with an {@code ENCRYPT} {@code byte[]} attribute: a {@code bytea} column holding the packed record. */
    public static class SecureBlob extends SetNameDescriptionImpl {
        public static final NVConfig NVC_PAYLOAD = NVConfigManager.createNVConfig(
                "payload", "Binary content, encrypted at rest", "Payload", false, true, false, false, byte[].class, FilterType.ENCRYPT);
        public static final NVConfigEntity NVC_SECURE_BLOB = new NVConfigEntityPortable(
                "secure_blob", null, "SecureBlob", true, false, false, false, SecureBlob.class,
                SUS.toNVConfigList(NVC_PAYLOAD), null, false, SetNameDescriptionImpl.NVC_NAME_DESCRIPTION_IMPL);

        public SecureBlob() {
            super(NVC_SECURE_BLOB);
        }

        public byte[] getPayload() {
            return lookupValue(NVC_PAYLOAD);
        }

        /**
         * Through {@code NVEntity.setValue}: since core 2.4.1 (user, 2026-12-02) a bare {@code FilterType.ENCRYPT}
         * attribute skips the filter's {@code validate}, so a {@code byte[]} no longer hits the
         * {@code ValueFilter<String, String>} cast.
         */
        public void setPayload(byte[] payload) {
            setValue(NVC_PAYLOAD, payload);
        }
    }

    /** {@code ENCRYPT_MASK} on a {@code byte[]}: refused by the attribute gate (a mask is a text fragment). */
    public static class MaskedBlob extends SetNameDescriptionImpl {
        public static final NVConfig NVC_PAYLOAD = NVConfigManager.createNVConfig(
                "payload", "Masked binary content", "Payload", false, true, false, false, byte[].class, FilterType.ENCRYPT_MASK);
        public static final NVConfigEntity NVC_MASKED_BLOB = new NVConfigEntityPortable(
                "masked_blob", null, "MaskedBlob", true, false, false, false, MaskedBlob.class,
                SUS.toNVConfigList(NVC_PAYLOAD), null, false, SetNameDescriptionImpl.NVC_NAME_DESCRIPTION_IMPL);

        public MaskedBlob() {
            super(NVC_MASKED_BLOB);
        }
    }

    /** Binary-clean payload: starts with the record's version byte, holds zeros and every byte value. */
    private static byte[] payload(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        b[0] = (byte) EncryptedData.VERSION;
        b[1] = 0;
        b[2] = (byte) 0xFF;
        return b;
    }

    private static byte[] rawPayload(H2PDataStore store, String guid) throws Exception {
        Object v = CryptoTestSupport.rawColumn(store, SecureBlob.NVC_SECURE_BLOB.getName(), "payload", guid);
        assertTrue(v == null || v instanceof byte[], "bytea column, got " + (v != null ? v.getClass() : null));
        return (byte[]) v;
    }

    private static SecureBlob blobById(H2PDataStore store, String guid) { return H2PFieldCryptoTest.<SecureBlob>byId(store, SecureBlob.NVC_SECURE_BLOB, guid); }

    @Test
    public void encryptedBlob_roundTrip_update_patch_empty_delete() throws Exception {
        login(ds);
        byte[] clear = payload(100 * 1024, 1);
        SecureBlob blob = new SecureBlob();
        blob.setName("blob");
        blob.setPayload(clear);
        blob = ds.insert(blob);
        assertSame(clear, blob.getPayload(), "the caller's object keeps its clear bytes");

        byte[] stored = rawPayload(ds, blob.getGUID());
        assertNotNull(stored);
        assertFalse(Arrays.equals(clear, stored), "sealed in the column");
        EncryptedData record = CipherCodecs.EDDecoder.decode(stored);
        assertEquals("A256GCM", record.getAlgorithm());
        assertEquals(byte[].class.getName(), record.getDataType(), "data_type names the binary type");
        assertNull(record.getMask(), "no mask on binary content");
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, blob.getGUID()), "exactly one entity key row");

        assertArrayEquals(clear, blobById(ds, blob.getGUID()).getPayload(), "the owner reads the bytes back, binary-clean");

        // full update re-seals (fresh IV: the column changes), still one key
        byte[] clear2 = payload(64 * 1024, 2);
        SecureBlob edit = blobById(ds, blob.getGUID());
        edit.setPayload(clear2);
        ds.update(edit);
        byte[] stored2 = rawPayload(ds, blob.getGUID());
        assertFalse(Arrays.equals(stored, stored2), "re-sealed on update");
        assertArrayEquals(clear2, blobById(ds, blob.getGUID()).getPayload());
        assertEquals(1, CryptoTestSupport.countKeyRows(ds, blob.getGUID()), "still one key row");

        // a patch that does not name the blob leaves the column byte-for-byte
        SecureBlob renamed = blobById(ds, blob.getGUID());
        renamed.setName("blob renamed");
        ds.patch(renamed, true, false, false, true, "name");
        assertArrayEquals(stored2, rawPayload(ds, blob.getGUID()), "column untouched by a patch of other fields");
        assertEquals("blob renamed", blobById(ds, blob.getGUID()).getName());

        // a patch that names the blob writes it
        byte[] clear3 = payload(1024, 3);
        SecureBlob patched = blobById(ds, blob.getGUID());
        patched.setPayload(clear3);
        ds.patch(patched, true, false, false, true, "payload");
        assertFalse(Arrays.equals(stored2, rawPayload(ds, blob.getGUID())));
        assertArrayEquals(clear3, blobById(ds, blob.getGUID()).getPayload());

        // empty array clears the column; the read value is null
        SecureBlob emptied = blobById(ds, blob.getGUID());
        emptied.setPayload(new byte[0]);
        ds.update(emptied);
        assertNull(rawPayload(ds, blob.getGUID()), "empty ⇒ NULL column");
        assertNull(blobById(ds, blob.getGUID()).getPayload());

        // the key row goes with the entity
        assertTrue(ds.delete(emptied, false));
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, blob.getGUID()));
    }

    @Test
    public void encryptedBlob_nonOwner_rowAbsent_readGrantOpensBytes() throws Exception {
        login(ds);
        byte[] clear = payload(4096, 4);
        SecureBlob blob = new SecureBlob();
        blob.setName("shared blob");
        blob.setPayload(clear);
        blob = ds.insert(blob);
        final String guid = blob.getGUID();

        String stranger = login(ds);
        assertTrue(ds.searchByID(SecureBlob.NVC_SECURE_BLOB, guid).isEmpty(), "no read permission: the row is not returned");
        TestSecurityController.grant(guid, stranger, "read");
        assertArrayEquals(clear, blobById(ds, guid).getPayload(), "a read share opens the bytes through the owner's chain");

        TestSecurityController.currentSubject = null;
        assertTrue(ds.searchByID(SecureBlob.NVC_SECURE_BLOB, guid).isEmpty(), "nobody bound sees nothing");

        TestSecurityController.systemRun(() -> ds.delete(SecureBlob.NVC_SECURE_BLOB, new QueryMatch<>(RelationalOperator.EQUAL, guid, "guid"))); // leave nothing on a shared database
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, guid));
    }

    @Test
    public void encryptedBlob_dumpCarriesBytesBesideEntity_restoreReadable() throws Exception {
        String owner = login(ds);
        byte[] clear = payload(8192, 5);
        SecureBlob blob = new SecureBlob();
        blob.setName("dumped blob");
        blob.setPayload(clear);
        blob = ds.insert(blob);
        final String guid = blob.getGUID();

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        TestSecurityController.system(() -> ds.dump(bos, false, SecureBlob.NVC_SECURE_BLOB, EncapsulatedKey.NVCE_ENCAPSULATED_KEY));
        String dump = bos.toString(StandardCharsets.UTF_8);
        assertFalse(dump.contains(SharedBase64.encodeAsString(Base64Type.DEFAULT, clear)), "dump never carries the clear bytes");
        assertTrue(dump.contains("\"enc\":{\"payload\":\""), "the column bytes ride beside the entity line");
        // the entity JSON of the line carries no content for the blob (raw mode leaves it null; the
        // serializer may still print the key, as "payload:bytes", with a null/empty value)
        String entityLine = null;
        for (String line : dump.split("\n")) {
            if (line.contains(guid) && line.contains("\"k\":\"entity\"")) { entityLine = line; break; }
        }
        assertNotNull(entityLine, "entity line in the dump");
        com.google.gson.JsonObject v = com.google.gson.JsonParser.parseString(entityLine).getAsJsonObject().getAsJsonObject("v");
        for (String key : v.keySet()) {
            if (key.startsWith("payload")) {
                com.google.gson.JsonElement e = v.get(key);
                assertTrue(e.isJsonNull() || (e.isJsonPrimitive() && e.getAsString().isEmpty()),
                        "no blob content in the entity JSON: " + key + "=" + e);
            }
        }

        H2PDataStore target = CryptoTestSupport.newStore("h2p_field_crypto_blob_restore_" + UUID.randomUUID().toString().replace("-", ""), true, true);
        try {
            TestSecurityController.system(() -> target.restore(new ByteArrayInputStream(bos.toByteArray()), RestoreMode.MERGE));
            assertArrayEquals(rawPayload(ds, guid), rawPayload(target, guid), "restore writes the bytes verbatim");
            TestSecurityController.currentSubject = owner;
            assertArrayEquals(clear, blobById(target, guid).getPayload(), "same master key + key rows: the owner reads the bytes");
        } finally {
            target.close();
            TestSecurityController.systemRun(() -> ds.delete(SecureBlob.NVC_SECURE_BLOB, new QueryMatch<>(RelationalOperator.EQUAL, guid, "guid"))); // leave nothing on a shared database
        }
        assertEquals(0, CryptoTestSupport.countKeyRows(ds, guid));
    }

    @Test
    public void encryptMaskOnBlob_refusedByTheGate() {
        login(ds);
        MaskedBlob m = new MaskedBlob();
        m.setName("masked");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ds.insert(m));
        assertTrue(e.getMessage().contains("ENCRYPT_MASK") && e.getMessage().contains("byte[]"), e.getMessage());
    }
}
