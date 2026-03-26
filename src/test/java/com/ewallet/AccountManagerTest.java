package com.ewallet;

import com.ewallet.account.Account;
import com.ewallet.account.AccountManager;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Unit tests for AccountManager.
 */
public class AccountManagerTest {

    private AccountManager accountManager;

    @Before
    public void setUp() {
        accountManager = new AccountManager(1);
    }

    @Test
    public void testCreateAccount() {
        Account account = accountManager.createAccount("Alice", 1000);
        
        assertNotNull(account);
        assertEquals("Alice", account.getCustomerName());
        assertEquals(1000, account.getBalance());
        assertEquals(1, account.getPartitionId());
        assertTrue(account.getAccountId().startsWith("P1-"));
    }

    @Test
    public void testGetAccount() {
        Account created = accountManager.createAccount("Bob", 2000);
        Account retrieved = accountManager.getAccount(created.getAccountId());
        
        assertNotNull(retrieved);
        assertEquals(created.getAccountId(), retrieved.getAccountId());
        assertEquals(2000, retrieved.getBalance());
    }

    @Test
    public void testGetBalance() {
        Account account = accountManager.createAccount("Charlie", 3000);
        Long balance = accountManager.getBalance(account.getAccountId());
        
        assertEquals(Long.valueOf(3000), balance);
    }

    @Test
    public void testAccountExists() {
        Account account = accountManager.createAccount("David", 4000);
        
        assertTrue(accountManager.accountExists(account.getAccountId()));
        assertFalse(accountManager.accountExists("P1-9999999"));
    }

    @Test
    public void testTransferWithinPartition() {
        Account account1 = accountManager.createAccount("Alice", 1000);
        Account account2 = accountManager.createAccount("Bob", 500);
        
        boolean success = accountManager.transferWithinPartition(
            account1.getAccountId(),
            account2.getAccountId(),
            300
        );
        
        assertTrue(success);
        assertEquals(700, account1.getBalance());
        assertEquals(800, account2.getBalance());
    }

    @Test
    public void testTransferInsufficientBalance() {
        Account account1 = accountManager.createAccount("Alice", 100);
        Account account2 = accountManager.createAccount("Bob", 500);
        
        boolean success = accountManager.transferWithinPartition(
            account1.getAccountId(),
            account2.getAccountId(),
            200
        );
        
        assertFalse(success);
        assertEquals(100, account1.getBalance());
        assertEquals(500, account2.getBalance());
    }

    @Test
    public void testAccountVersionIncrement() {
        Account account = accountManager.createAccount("Alice", 1000);
        long initialVersion = account.getVersion();
        
        account.debit(100);
        assertTrue(account.getVersion() > initialVersion);
        
        account.credit(50);
        assertTrue(account.getVersion() > initialVersion + 1);
    }

    @Test
    public void testMultipleAccountsUniqueIds() {
        Account account1 = accountManager.createAccount("Alice", 1000);
        Account account2 = accountManager.createAccount("Bob", 2000);
        Account account3 = accountManager.createAccount("Charlie", 3000);
        
        assertNotEquals(account1.getAccountId(), account2.getAccountId());
        assertNotEquals(account2.getAccountId(), account3.getAccountId());
        assertNotEquals(account1.getAccountId(), account3.getAccountId());
    }

    @Test
    public void testDebitOperation() {
        Account account = accountManager.createAccount("Alice", 1000);
        
        boolean success = account.debit(300);
        assertTrue(success);
        assertEquals(700, account.getBalance());
        
        // Insufficient balance
        success = account.debit(800);
        assertFalse(success);
        assertEquals(700, account.getBalance());
    }

    @Test
    public void testCreditOperation() {
        Account account = accountManager.createAccount("Alice", 1000);
        
        account.credit(500);
        assertEquals(1500, account.getBalance());
        
        account.credit(200);
        assertEquals(1700, account.getBalance());
    }
}
